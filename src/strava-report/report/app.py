import json
import os
import re
from datetime import datetime, timedelta
from functools import lru_cache
from xml.sax.saxutils import escape as xml_escape

import requests
from flask import Flask, render_template_string, request, Response
from google.cloud import bigquery

app = Flask(__name__)
client = bigquery.Client(project="secret-compass-181513")

ACTIVITIES_TABLE = os.environ.get(
    "ACTIVITIES_TABLE", "secret-compass-181513.strava.activities_features"
)
ROUTES_TABLE = os.environ.get(
    "ROUTES_TABLE", "secret-compass-181513.strava.routes_features"
)

SURFACE_CLASS_LABELS = {
    "paved": "Paved",
    "mostly_paved": "Mostly paved",
    "mixed": "Mixed surfaces",
    "mostly_unpaved": "Mostly unpaved",
}

NOMINATIM_SEARCH_URL = "https://nominatim.openstreetmap.org/search"
NOMINATIM_HEADERS = {"User-Agent": "strava-report/1.0"}

HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Stravia Dashboard</title>
    <link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E%3Ccircle cx='32' cy='32' r='30' fill='%23fc4c02'/%3E%3Cpath d='M16 38 L32 18 L48 38' fill='none' stroke='%23ffffff' stroke-width='7' stroke-linecap='round' stroke-linejoin='round'/%3E%3Cpath d='M22 50 L32 38 L42 50' fill='none' stroke='%23ffffff' stroke-width='7' stroke-linecap='round' stroke-linejoin='round'/%3E%3C/svg%3E">
    <script src="https://cdn.tailwindcss.com"></script>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
    <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
</head>
<body class="bg-gray-900 text-gray-100 font-sans p-6">
    <div class="max-w-7xl mx-auto">
        <!-- Header -->
        <header class="mb-6 flex justify-between items-center border-b border-gray-800 pb-4">
            <div class="flex items-center gap-6">
                <h1 class="text-2xl font-bold tracking-tight text-orange-500">Stravia</h1>
                <nav class="flex gap-2">
                    <a href="/" class="text-sm font-medium bg-orange-600 text-white px-3 py-1.5 rounded-lg border border-orange-500 transition">Dashboard</a>
                    <a href="/routes" class="text-sm bg-gray-800 hover:bg-gray-700 text-gray-300 px-3 py-1.5 rounded-lg border border-gray-700 transition">Routes</a>
                </nav>
            </div>
            <a href="/" class="text-sm bg-gray-800 hover:bg-gray-700 text-gray-300 px-4 py-2 rounded-lg border border-gray-700 transition">Reset Filters</a>
        </header>

        <!-- Metrics Tile -->
        <div class="grid grid-cols-1 md:grid-cols-4 gap-4 mb-6">
            <div class="bg-gray-800 p-5 rounded-xl border border-gray-700 shadow">
                <p class="text-xs font-medium uppercase tracking-wider text-gray-400">Total Kilometers</p>
                <p class="text-3xl font-extrabold mt-1 text-white">{{ "%.1f"|format(total_distance) }} km</p>
            </div>
            <div class="bg-gray-800 p-5 rounded-xl border border-gray-700 shadow">
                <p class="text-xs font-medium uppercase tracking-wider text-gray-400">Activities Count</p>
                <p class="text-3xl font-extrabold mt-1 text-white">{{ total_activities }}</p>
            </div>
        </div>

        <!-- Filters Form -->
        <form method="GET" action="/" class="bg-gray-800 p-4 rounded-xl border border-gray-700 mb-6 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-4 items-end">
            <div>
                <label class="block text-xs font-medium text-gray-400 mb-1">Bike</label>
                <select name="bike" class="w-full bg-gray-900 border border-gray-700 rounded-lg p-2 text-sm text-gray-200">
                    <option value="">All Bikes</option>
                    {% for b in filter_options.bikes %}
                    <option value="{{ b }}" {% if selected_bike == b %}selected{% endif %}>{{ b }}</option>
                    {% endfor %}
                </select>
            </div>
            <div>
                <label class="block text-xs font-medium text-gray-400 mb-1">Activity Type</label>
                <select name="type" class="w-full bg-gray-900 border border-gray-700 rounded-lg p-2 text-sm text-gray-200">
                    <option value="">All Types</option>
                    {% for t in filter_options.types %}
                    <option value="{{ t }}" {% if selected_type == t %}selected{% endif %}>{{ t }}</option>
                    {% endfor %}
                </select>
            </div>
            <div>
                <label class="block text-xs font-medium text-gray-400 mb-1">Date Range</label>
                <select name="date_range" class="w-full bg-gray-900 border border-gray-700 rounded-lg p-2 text-sm text-gray-200">
                    <option value="this_month" {% if selected_date_range == 'this_month' %}selected{% endif %}>This Month</option>
                    <option value="last_30" {% if selected_date_range == 'last_30' %}selected{% endif %}>Last 30 Days</option>
                    <option value="this_year" {% if selected_date_range == 'this_year' %}selected{% endif %}>This Year</option>
                    <option value="all" {% if selected_date_range == 'all' %}selected{% endif %}>All Time</option>
                </select>
            </div>
            <div>
                <label class="block text-xs font-medium text-gray-400 mb-1">Min Distance (km): <span id="distVal">{{ selected_min_dist }}</span></label>
                <input type="range" name="min_dist" min="0" max="150" step="1" value="{{ selected_min_dist }}"
                       oninput="document.getElementById('distVal').innerText=this.value"
                       class="w-full accent-orange-500 bg-gray-900 cursor-pointer">
            </div>
            <div class="flex items-center gap-2 pb-1">
                <input type="checkbox" name="exclude_commutes" id="exclude_commutes" {% if exclude_commutes %}checked{% endif %}
                       class="w-4 h-4 accent-orange-500 bg-gray-900 border-gray-700 rounded cursor-pointer">
                <label for="exclude_commutes" class="text-xs font-medium text-gray-300 cursor-pointer">Exclude Commutes</label>
            </div>
            <div class="sm:col-span-2 lg:col-span-5 flex gap-2">
                <button type="submit" class="w-full bg-orange-600 hover:bg-orange-500 text-white font-medium py-2 px-4 rounded-lg text-sm transition">Apply Filter</button>
            </div>
        </form>

        <!-- Distance Chart Section -->
        <div class="bg-gray-800 p-6 rounded-xl border border-gray-700 shadow mb-6">
            <h2 class="text-xl font-semibold mb-4 text-gray-200">Distance Chart ({{ chart_mode | capitalize }})</h2>
            <div class="relative h-72">
                <canvas id="stravaChart"></canvas>
            </div>
        </div>

        <!-- Activity List Container -->
        <div class="bg-gray-800 rounded-xl border border-gray-700 overflow-hidden shadow mb-6">
            <!-- Header Toolbar (Search Box) -->
            <div class="p-4 border-b border-gray-700 flex justify-between items-center bg-gray-900/40">
                <h3 class="font-semibold text-gray-200">Activities</h3>
                <div class="w-72">
                    <input type="text" id="tableSearch" placeholder="Search ride name..."
                           class="w-full bg-gray-900 border border-gray-700 rounded-lg px-3 py-1.5 text-sm text-gray-200 focus:outline-none focus:border-orange-500"
                           onkeyup="filterTable()">
                </div>
            </div>

            <div id="activityList" class="divide-y divide-gray-700/50">
                {% for row in rows %}
                <div class="activity-card flex flex-col sm:flex-row gap-4 p-4 hover:bg-gray-700/20 transition">
                    <div class="activity-map-container shrink-0 w-full sm:w-52 h-40 bg-gray-900 rounded-lg border border-gray-700 relative overflow-hidden">
                        {% if row.map_polyline %}
                        <div class="activity-map w-full h-full absolute inset-0 {% if row.photos %}tab-map-pane{% endif %}" data-polyline="{{ row.map_polyline }}"></div>
                        {% endif %}

                        {% if row.photos %}
                        <div class="activity-photos-carousel w-full h-full absolute inset-0 bg-gray-900 flex flex-col {% if row.map_polyline %}hidden tab-photos-pane{% endif %}" data-photos-carousel>
                            <div class="flex-1 relative overflow-hidden flex items-center justify-center">
                                {% for photo_url in row.photos %}
                                <a href="{{ photo_url }}" target="_blank" class="absolute inset-0 w-full h-full photo-slide {% if not loop.first %}hidden{% endif %}">
                                    <img src="{{ photo_url }}" alt="Activity photo" class="w-full h-full object-cover">
                                </a>
                                {% endfor %}
                                {% if row.photos|length > 1 %}
                                <button type="button" class="absolute left-1.5 top-1/2 -translate-y-1/2 bg-black/70 hover:bg-black text-white rounded-full w-6 h-6 flex items-center justify-center text-xs shadow transition carousel-prev z-10">‹</button>
                                <button type="button" class="absolute right-1.5 top-1/2 -translate-y-1/2 bg-black/70 hover:bg-black text-white rounded-full w-6 h-6 flex items-center justify-center text-xs shadow transition carousel-next z-10">›</button>
                                <div class="absolute bottom-1 left-0 right-0 flex justify-center gap-1 z-10 pointer-events-none">
                                    {% for photo_url in row.photos %}
                                    <span class="w-1.5 h-1.5 rounded-full bg-white/50 {% if loop.first %}bg-white shadow-sm{% endif %} dot-indicator"></span>
                                    {% endfor %}
                                </div>
                                {% endif %}
                            </div>
                        </div>

                        {% if row.map_polyline %}
                        <div class="absolute top-2 right-2 z-[1000] flex bg-gray-900/80 backdrop-blur border border-gray-700 rounded-md text-[10px] overflow-hidden shadow">
                            <button type="button" class="px-2 py-0.5 bg-orange-600 text-white font-medium tab-map transition" onclick="switchActivityCardView(this, 'map')">Map</button>
                            <button type="button" class="px-2 py-0.5 text-gray-300 hover:text-white tab-photos transition" onclick="switchActivityCardView(this, 'photos')">Photos ({{ row.photos|length }})</button>
                        </div>
                        {% endif %}
                        {% endif %}

                        {% if not row.map_polyline and not row.photos %}
                        <div class="w-full h-full flex items-center justify-center text-xs text-gray-500">No GPS data</div>
                        {% endif %}
                    </div>
                    <div class="flex-1 min-w-0">
                        <div class="flex justify-between items-start gap-2 mb-2">
                            <a href="https://www.strava.com/activities/{{ row.id }}" target="_blank" class="ride-name text-orange-400 hover:text-orange-300 hover:underline font-medium text-base flex items-center gap-1">
                                {{ row.name }}
                                <svg class="w-3.5 h-3.5 opacity-70" fill="none" stroke="currentColor" stroke-width="2" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" d="M10 6H6a2 2 0 00-2 2v10a2 2 0 002 2h10a2 2 0 002-2v-4M14 4h6m0 0v6m0-6L10 14"></path></svg>
                            </a>
                            <span class="text-xs text-gray-500 whitespace-nowrap">{{ row.start_date_formatted }}</span>
                        </div>
                        <p class="text-xs text-gray-400 mb-3">{{ row.type }}{% if row.bike %} · {{ row.bike }}{% endif %}</p>
                        <div class="grid grid-cols-2 md:grid-cols-4 gap-x-4 gap-y-3 text-sm">
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Distance</p>
                                <div class="flex items-center gap-2 mt-0.5">
                                    <span class="font-mono text-gray-100">{{ "%.1f"|format(row.distance_km) }} km</span>
                                    <div class="w-16 bg-gray-700 rounded-full h-1.5 overflow-hidden">
                                        <div class="bg-orange-500 h-1.5 rounded-full" style="width: {{ [row.distance_km * 2, 100]|min }}%"></div>
                                    </div>
                                </div>
                            </div>
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Moving Time</p>
                                <p class="font-mono text-gray-100 mt-0.5">{{ row.moving_time_formatted }}</p>
                            </div>
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Elapsed Time</p>
                                <p class="font-mono text-gray-100 mt-0.5">{{ row.elapsed_time_formatted }}</p>
                            </div>
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Elevation</p>
                                <p class="font-mono text-gray-100 mt-0.5">{{ row.total_elevation_gain | int }} m</p>
                            </div>
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Avg Speed</p>
                                <p class="font-mono text-gray-100 mt-0.5">{{ "%.1f"|format(row.average_speed_kmh or 0) }} km/h</p>
                            </div>
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Avg HR</p>
                                <p class="font-mono text-gray-100 mt-0.5">{{ "%.0f"|format(row.average_heartrate) if row.average_heartrate else '--' }} bpm</p>
                            </div>
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Avg Watts</p>
                                <p class="font-mono text-gray-100 mt-0.5">{{ "%.0f"|format(row.average_watts) if row.average_watts else '--' }} W</p>
                            </div>
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Kudos</p>
                                <p class="font-mono text-gray-100 mt-0.5">{{ row.kudos_count or 0 }}</p>
                            </div>
                        </div>
                        {% if row.description %}
                        <p class="text-xs text-gray-400 mt-3 italic">"{{ row.description[:140] }}{% if row.description|length > 140 %}...{% endif %}"</p>
                        {% endif %}
                        {% if row.photos %}
                        <details class="mt-3 text-xs text-gray-400">
                            <summary class="cursor-pointer text-orange-400 hover:text-orange-300 font-medium inline-flex items-center gap-1 select-none">
                                📷 Photos ({{ row.photos|length }})
                            </summary>
                            <div class="flex gap-2 overflow-x-auto py-2 mt-2 scrollbar-thin">
                                {% for photo_url in row.photos %}
                                <a href="{{ photo_url }}" target="_blank" class="shrink-0 w-24 h-24 rounded-lg overflow-hidden border border-gray-700 hover:border-orange-500 transition shadow">
                                    <img src="{{ photo_url }}" alt="Activity photo" class="w-full h-full object-cover">
                                </a>
                                {% endfor %}
                            </div>
                        </details>
                        {% endif %}
                    </div>
                </div>
                {% endfor %}
            </div>

            <!-- Pagination Footer -->
            <div class="p-4 border-t border-gray-700 bg-gray-900/40 flex justify-between items-center text-sm text-gray-400">
                <span>Showing page {{ page }} of {{ total_pages }} ({{ total_activities }} total activities)</span>
                <div class="flex gap-2">
                    {% if page > 1 %}
                    <a href="?bike={{ selected_bike }}&type={{ selected_type }}&date_range={{ selected_date_range }}&min_dist={{ selected_min_dist }}{% if exclude_commutes %}&exclude_commutes=on{% endif %}&page={{ page - 1 }}"
                       class="bg-gray-800 hover:bg-gray-700 text-gray-200 px-3 py-1.5 rounded-lg border border-gray-700 transition">Previous</a>
                    {% endif %}
                    {% if page < total_pages %}
                    <a href="?bike={{ selected_bike }}&type={{ selected_type }}&date_range={{ selected_date_range }}&min_dist={{ selected_min_dist }}{% if exclude_commutes %}&exclude_commutes=on{% endif %}&page={{ page + 1 }}"
                       class="bg-gray-800 hover:bg-gray-700 text-gray-200 px-3 py-1.5 rounded-lg border border-gray-700 transition">Next</a>
                    {% endif %}
                </div>
            </div>
        </div>
    </div>

    <script>
        const chartData = {{ chart_data | tojson }};
        const ctx = document.getElementById('stravaChart').getContext('2d');
        new Chart(ctx, {
            type: 'bar',
            data: {
                labels: chartData.labels,
                datasets: chartData.datasets
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                plugins: {
                    legend: { display: chartData.datasets.length > 1, labels: { color: '#9ca3af' } }
                },
                scales: {
                    x: { stacked: true, grid: { color: '#374151' }, ticks: { color: '#9ca3af' } },
                    y: { stacked: true, grid: { color: '#374151' }, ticks: { color: '#9ca3af' } }
                }
            }
        });

        function filterTable() {
            let filter = document.getElementById('tableSearch').value.toLowerCase();
            document.querySelectorAll('#activityList .activity-card').forEach(card => {
                let nameEl = card.querySelector('.ride-name');
                let txtValue = nameEl ? (nameEl.textContent || nameEl.innerText) : '';
                card.style.display = txtValue.toLowerCase().indexOf(filter) > -1 ? "" : "none";
            });
        }

        function decodePolyline(str, precision = 5) {
            let index = 0, lat = 0, lng = 0;
            const coordinates = [], factor = Math.pow(10, precision);
            while (index < str.length) {
                let byte = 0, shift = 0, result = 0;
                do { byte = str.charCodeAt(index++) - 63; result |= (byte & 0x1f) << shift; shift += 5; } while (byte >= 0x20);
                lat += ((result & 1) ? ~(result >> 1) : (result >> 1));
                shift = 0; result = 0;
                do { byte = str.charCodeAt(index++) - 63; result |= (byte & 0x1f) << shift; shift += 5; } while (byte >= 0x20);
                lng += ((result & 1) ? ~(result >> 1) : (result >> 1));
                coordinates.push([lat / factor, lng / factor]);
            }
            return coordinates;
        }

        const mapObserver = new IntersectionObserver((entries, observer) => {
            entries.forEach(entry => {
                if (!entry.isIntersecting) return;
                observer.unobserve(entry.target);
                const el = entry.target;
                const points = decodePolyline(el.dataset.polyline);
                if (!points.length) return;
                const map = L.map(el, { scrollWheelZoom: false, attributionControl: false });
                el._leaflet_map = map;
                L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', { maxZoom: 19 }).addTo(map);
                L.polyline(points, { color: '#fc4c02', weight: 3, opacity: 0.9 }).addTo(map);
                map.fitBounds(L.latLngBounds(points), { padding: [8, 8] });
            });
        }, { rootMargin: '150px' });

        document.querySelectorAll('.activity-map[data-polyline]').forEach(el => mapObserver.observe(el));

        function switchActivityCardView(btn, viewType) {
            const container = btn.closest('.activity-map-container');
            const mapEl = container.querySelector('.activity-map');
            const photosEl = container.querySelector('[data-photos-carousel]');
            const tabMap = container.querySelector('.tab-map');
            const tabPhotos = container.querySelector('.tab-photos');

            if (viewType === 'map') {
                if (mapEl) mapEl.classList.remove('hidden');
                if (photosEl) photosEl.classList.add('hidden');
                if (tabMap) { tabMap.className = 'px-2 py-0.5 bg-orange-600 text-white font-medium tab-map transition'; }
                if (tabPhotos) { tabPhotos.className = 'px-2 py-0.5 text-gray-300 hover:text-white tab-photos transition'; }
                if (mapEl && mapEl._leaflet_map) {
                    window.setTimeout(() => {
                        mapEl._leaflet_map.invalidateSize();
                    }, 50);
                }
            } else {
                if (mapEl) mapEl.classList.add('hidden');
                if (photosEl) photosEl.classList.remove('hidden');
                if (tabMap) { tabMap.className = 'px-2 py-0.5 text-gray-300 hover:text-white tab-map transition'; }
                if (tabPhotos) { tabPhotos.className = 'px-2 py-0.5 bg-orange-600 text-white font-medium tab-photos transition'; }
            }
        }

        // Carousel image cycling
        document.addEventListener('click', function(e) {
            if (e.target.classList.contains('carousel-next') || e.target.classList.contains('carousel-prev')) {
                const carousel = e.target.closest('[data-photos-carousel]');
                if (!carousel) return;
                const slides = carousel.querySelectorAll('.photo-slide');
                const dots = carousel.querySelectorAll('.dot-indicator');
                if (slides.length <= 1) return;
                let currentIndex = Array.from(slides).findIndex(s => !s.classList.contains('hidden'));
                slides[currentIndex].classList.add('hidden');
                if (dots[currentIndex]) dots[currentIndex].classList.remove('bg-white', 'shadow-sm');
                if (dots[currentIndex]) dots[currentIndex].classList.add('bg-white/50');

                if (e.target.classList.contains('carousel-next')) {
                    currentIndex = (currentIndex + 1) % slides.length;
                } else {
                    currentIndex = (currentIndex - 1 + slides.length) % slides.length;
                }
                slides[currentIndex].classList.remove('hidden');
                if (dots[currentIndex]) {
                    dots[currentIndex].classList.remove('bg-white/50');
                    dots[currentIndex].classList.add('bg-white', 'shadow-sm');
                }
            }
        });
    </script>
</body>
</html>
"""

ROUTES_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Stravia Routes</title>
    <link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E%3Ccircle cx='32' cy='32' r='30' fill='%23fc4c02'/%3E%3Cpath d='M16 38 L32 18 L48 38' fill='none' stroke='%23ffffff' stroke-width='7' stroke-linecap='round' stroke-linejoin='round'/%3E%3Cpath d='M22 50 L32 38 L42 50' fill='none' stroke='%23ffffff' stroke-width='7' stroke-linecap='round' stroke-linejoin='round'/%3E%3C/svg%3E">
    <script src="https://cdn.tailwindcss.com"></script>
    <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
    <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
</head>
<body class="bg-gray-900 text-gray-100 font-sans p-6">
    <div class="max-w-7xl mx-auto">
        <!-- Header -->
        <header class="mb-6 flex justify-between items-center border-b border-gray-800 pb-4">
            <div class="flex items-center gap-6">
                <h1 class="text-2xl font-bold tracking-tight text-orange-500">Stravia</h1>
                <nav class="flex gap-2">
                    <a href="/" class="text-sm bg-gray-800 hover:bg-gray-700 text-gray-300 px-3 py-1.5 rounded-lg border border-gray-700 transition">Dashboard</a>
                    <a href="/routes" class="text-sm font-medium bg-orange-600 text-white px-3 py-1.5 rounded-lg border border-orange-500 transition">Routes</a>
                </nav>
            </div>
            <a href="/routes" class="text-sm bg-gray-800 hover:bg-gray-700 text-gray-300 px-4 py-2 rounded-lg border border-gray-700 transition">Reset Filters</a>
        </header>

        <!-- Metrics Tile -->
        <div class="grid grid-cols-1 md:grid-cols-4 gap-4 mb-6">
            <div class="bg-gray-800 p-5 rounded-xl border border-gray-700 shadow">
                <p class="text-xs font-medium uppercase tracking-wider text-gray-400">Saved Routes</p>
                <p class="text-3xl font-extrabold mt-1 text-white">{{ library_total if library_total is not none else total_routes }}</p>
            </div>
            {% if geo_name %}
            <div class="bg-gray-800 p-5 rounded-xl border border-orange-500/50 shadow md:col-span-3">
                <p class="text-xs font-medium uppercase tracking-wider text-gray-400">Location Matches</p>
                <p class="text-lg font-semibold mt-1 text-gray-200">Routes in or within {{ radius_km }} km of "{{ geo_name }}"</p>
            </div>
            {% endif %}
        </div>

        <!-- Search Form -->
        <form method="GET" action="/routes" class="bg-gray-800 p-4 rounded-xl border border-gray-700 mb-6 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-6 gap-4 items-end">
            <div class="lg:col-span-2">
                <label class="block text-xs font-medium text-gray-400 mb-1">Search</label>
                <input type="text" name="q" id="qInput" value="{{ selected_q }}" placeholder="Route name, keyword, or place (e.g. Box Hill)..."
                       class="w-full bg-gray-900 border border-gray-700 rounded-lg p-2 text-sm text-gray-200 focus:outline-none focus:border-orange-500">
            </div>
            <div>
                <label class="block text-xs font-medium text-gray-400 mb-1">Source</label>
                <select name="source" id="sourceSelect" class="w-full bg-gray-900 border border-gray-700 rounded-lg p-2 text-sm text-gray-200">
                    <option value="" {% if not selected_source %}selected{% endif %}>All sources</option>
                    <option value="strava" {% if selected_source == 'strava' %}selected{% endif %}>Strava</option>
                    <option value="rwgps" {% if selected_source == 'rwgps' %}selected{% endif %}>RideWithGPS</option>
                </select>
            </div>
            <div>
                <label class="block text-xs font-medium text-gray-400 mb-1">Surface</label>
                <select name="surface" id="surfaceSelect" class="w-full bg-gray-900 border border-gray-700 rounded-lg p-2 text-sm text-gray-200">
                    <option value="" {% if not selected_surface %}selected{% endif %}>Any surface</option>
                    <option value="gravel" {% if selected_surface == 'gravel' %}selected{% endif %}>Gravel (30%+ unpaved)</option>
                    <option value="unpaved" {% if selected_surface == 'unpaved' %}selected{% endif %}>Mostly unpaved (70%+)</option>
                    <option value="paved" {% if selected_surface == 'paved' %}selected{% endif %}>Paved</option>
                </select>
            </div>
            <div>
                <label class="block text-xs font-medium text-gray-400 mb-1">Search Radius</label>
                <select name="radius_km" class="w-full bg-gray-900 border border-gray-700 rounded-lg p-2 text-sm text-gray-200">
                    {% for r in [5, 10, 25, 50, 100] %}
                    <option value="{{ r }}" {% if radius_km == r %}selected{% endif %}>{{ r }} km</option>
                    {% endfor %}
                </select>
            </div>
            <div>
                <label class="block text-xs font-medium text-gray-400 mb-1">Target Distance (km, ±20%): <span id="distVal">{{ 'Any' if selected_dist_km|int == 0 else selected_dist_km }}</span></label>
                <input type="range" name="dist_km" id="distSlider" min="0" max="200" step="5" value="{{ selected_dist_km }}"
                       class="w-full accent-orange-500 bg-gray-900 cursor-pointer">
            </div>
            <div>
                <label class="block text-xs font-medium text-gray-400 mb-1">Max Elevation (m): <span id="elevVal">{{ 'Any' if selected_max_elev|int == 0 else selected_max_elev }}</span></label>
                <input type="range" name="max_elev" id="elevSlider" min="0" max="3000" step="100" value="{{ selected_max_elev }}"
                       class="w-full accent-orange-500 bg-gray-900 cursor-pointer">
            </div>
            <button type="submit" title="Geocode the search text and match routes in/near that place (sliders and text filters apply live without this button)" class="bg-orange-600 hover:bg-orange-500 text-white font-medium py-2 px-4 rounded-lg text-sm transition sm:col-span-2 lg:col-span-1">Search map area</button>
        </form>

        <!-- Route List Container -->
        <div class="bg-gray-800 rounded-xl border border-gray-700 overflow-hidden shadow mb-6">
            <div class="p-4 border-b border-gray-700 flex justify-between items-center bg-gray-900/40">
                <h3 class="font-semibold text-gray-200">Routes</h3>
                <span id="resultsMeta" class="text-sm text-gray-400"></span>
            </div>

            <div id="routeList" class="divide-y divide-gray-700/50"></div>

            <!-- List Footer -->
            <div class="p-4 border-t border-gray-700 bg-gray-900/40 flex justify-between items-center text-sm text-gray-400">
                <span id="listMeta"></span>
                <button id="showMoreBtn" type="button"
                        class="bg-gray-800 hover:bg-gray-700 text-gray-200 px-3 py-1.5 rounded-lg border border-gray-700 transition hidden">Show 20 more</button>
            </div>
        </div>
    </div>

    <!-- Map Modal -->
    <div id="mapModal" class="fixed inset-0 bg-black/80 z-[9999] flex items-center justify-center p-4 hidden">
        <div class="bg-gray-800 border border-gray-700 rounded-xl max-w-4xl w-full h-[80vh] flex flex-col shadow-2xl overflow-hidden relative z-[10000]">
            <div class="p-4 border-b border-gray-700 flex justify-between items-center bg-gray-900">
                <h3 id="modalRouteName" class="font-bold text-lg text-orange-400">Route Map</h3>
                <button onclick="closeMapModal()" class="text-gray-400 hover:text-white text-xl font-bold px-2">&times;</button>
            </div>
            <div id="modalMapContainer" class="flex-1 w-full bg-gray-900 relative z-10"></div>
            <div id="elevPanel" class="hidden border-t border-gray-700 bg-gray-900 px-4 pt-2 pb-3 shrink-0">
                <div class="flex justify-between items-center text-xs text-gray-400 mb-1">
                    <span class="uppercase tracking-wider text-[10px] font-semibold text-gray-500">Elevation Profile</span>
                    <span id="elevStats" class="font-mono text-gray-300"></span>
                </div>
                <div id="elevChart" class="h-28"></div>
            </div>
        </div>
    </div>

    <script>
        function decodePolyline(str, precision = 5) {
            let index = 0, lat = 0, lng = 0;
            const coordinates = [], factor = Math.pow(10, precision);
            while (index < str.length) {
                let byte = 0, shift = 0, result = 0;
                do { byte = str.charCodeAt(index++) - 63; result |= (byte & 0x1f) << shift; shift += 5; } while (byte >= 0x20);
                lat += ((result & 1) ? ~(result >> 1) : (result >> 1));
                shift = 0; result = 0;
                do { byte = str.charCodeAt(index++) - 63; result |= (byte & 0x1f) << shift; shift += 5; } while (byte >= 0x20);
                lng += ((result & 1) ? ~(result >> 1) : (result >> 1));
                coordinates.push([lat / factor, lng / factor]);
            }
            return coordinates;
        }

        const mapObserver = new IntersectionObserver((entries, observer) => {
            entries.forEach(entry => {
                if (!entry.isIntersecting) return;
                observer.unobserve(entry.target);
                const el = entry.target;
                const points = decodePolyline(el.dataset.polyline);
                if (!points.length) return;
                const map = L.map(el, { scrollWheelZoom: false, attributionControl: false });
                L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', { maxZoom: 19 }).addTo(map);
                L.polyline(points, { color: '#fc4c02', weight: 3, opacity: 0.9 }).addTo(map);
                map.fitBounds(L.latLngBounds(points), { padding: [8, 8] });
            });
        }, { rootMargin: '150px' });

        function observeRouteMaps() {
            document.querySelectorAll('.route-map[data-polyline]:not([data-observed])').forEach(el => {
                el.setAttribute('data-observed', '1');
                mapObserver.observe(el);
            });
        }

        observeRouteMaps();

        let modalMap = null;
        let modalRouteLayer = null;
        function haversineM(a, b) {
            const R = 6371000, toRad = d => d * Math.PI / 180;
            const dLat = toRad(b[0] - a[0]), dLng = toRad(b[1] - a[1]);
            const s = Math.sin(dLat / 2) ** 2 +
                Math.cos(toRad(a[0])) * Math.cos(toRad(b[0])) * Math.sin(dLng / 2) ** 2;
            return 2 * R * Math.asin(Math.sqrt(s));
        }

        function bearingDeg(a, b) {
            const toRad = d => d * Math.PI / 180, toDeg = r => r * 180 / Math.PI;
            const y = Math.sin(toRad(b[1] - a[1])) * Math.cos(toRad(b[0]));
            const x = Math.cos(toRad(a[0])) * Math.sin(toRad(b[0])) -
                Math.sin(toRad(a[0])) * Math.cos(toRad(b[0])) * Math.cos(toRad(b[1] - a[1]));
            return (toDeg(Math.atan2(y, x)) + 360) % 360;
        }

        function addDirectionChevrons(layer, points) {
            // Encoded polylines are ordered start -> finish, so bearings are real
            // travel direction. Cap chevron count by widening spacing on long routes.
            let total = 0;
            for (let i = 1; i < points.length; i++) total += haversineM(points[i - 1], points[i]);
            if (total < 2000) return;
            const spacing = Math.max(400, total / 24);
            let acc = 0, next = spacing;
            for (let i = 1; i < points.length; i++) {
                acc += haversineM(points[i - 1], points[i]);
                while (acc >= next) {
                    const deg = bearingDeg(points[i - 1], points[i]).toFixed(1);
                    L.marker(points[i], {
                        interactive: false,
                        icon: L.divIcon({
                            className: '',
                            iconSize: [16, 16],
                            iconAnchor: [8, 8],
                            html: `<svg width="16" height="16" viewBox="0 0 24 24" style="transform: rotate(${deg}deg)"><path d="M5 16l7-8 7 8" fill="none" stroke="#ffffff" stroke-width="3.5" stroke-linecap="round" stroke-linejoin="round"></path></svg>`
                        })
                    }).addTo(layer);
                    next += spacing;
                }
            }
        }

        let elevToken = 0;
        let elevSeries = null;   // { points, dists, totalDist } for the chart currently shown
        let elevMarker = null;   // map dot synced with chart hover

        function showElevDot(frac) {
            if (!elevSeries || !modalMap || !modalRouteLayer) return;
            const target = frac * elevSeries.totalDist;
            let lo = 0, hi = elevSeries.dists.length - 1;
            while (lo < hi) {
                const mid = (lo + hi) >> 1;
                if (elevSeries.dists[mid] < target) lo = mid + 1; else hi = mid;
            }
            if (!elevMarker) {
                elevMarker = L.circleMarker(elevSeries.points[lo], {
                    radius: 6, color: '#ffffff', weight: 2, fillColor: '#fc4c02', fillOpacity: 1
                }).addTo(modalRouteLayer);
            } else {
                elevMarker.setLatLng(elevSeries.points[lo]);
            }
        }

        function hideElevDot() {
            if (elevMarker) { elevMarker.remove(); elevMarker = null; }
        }

        async function loadElevationProfile(points, elevGain, token) {
            elevSeries = null;
            hideElevDot();
            const panel = document.getElementById('elevPanel');
            const chartBox = document.getElementById('elevChart');
            panel.classList.remove('hidden');
            chartBox.innerHTML = '<p class="text-xs text-gray-500 text-center pt-10">Loading elevation profile…</p>';
            try {
                const step = Math.max(1, Math.floor(points.length / 150));
                const sampled = points.filter((_, i) => i % step === 0);
                const elevations = [];
                for (let i = 0; i < sampled.length; i += 100) {
                    const chunk = sampled.slice(i, i + 100);
                    const lats = chunk.map(p => p[0].toFixed(5)).join(',');
                    const lngs = chunk.map(p => p[1].toFixed(5)).join(',');
                    const resp = await fetch(`https://api.open-meteo.com/v1/elevation?latitude=${lats}&longitude=${lngs}`);
                    if (!resp.ok) throw new Error(`elevation API ${resp.status}`);
                    const data = await resp.json();
                    elevations.push(...data.elevation);
                }
                if (token !== elevToken) return;
                if (elevations.length !== sampled.length) throw new Error('incomplete elevation data');
                renderElevationChart(sampled, elevations, elevGain);
            } catch (e) {
                if (token !== elevToken) return;
                chartBox.innerHTML = '<p class="text-xs text-gray-500 text-center pt-10">Elevation profile unavailable right now.</p>';
            }
        }

        function renderElevationChart(points, elevations, elevGain) {
            const svgEl = () => document.getElementById('elevSvg');
            const moveCursor = e => {
                const svg = svgEl();
                if (!svg) return;
                const rect = svg.getBoundingClientRect();
                const frac = Math.min(1, Math.max(0, (e.clientX - rect.left) / rect.width));
                const cursor = document.getElementById('elevCursor');
                if (cursor) {
                    cursor.setAttribute('x1', frac * 600);
                    cursor.setAttribute('x2', frac * 600);
                    cursor.setAttribute('visibility', 'visible');
                }
                showElevDot(frac);
            };
            const leaveCursor = () => {
                const cursor = document.getElementById('elevCursor');
                if (cursor) cursor.setAttribute('visibility', 'hidden');
                hideElevDot();
            };
            const W = 600, H = 100, PADY = 8;
            const dists = [0];
            for (let i = 1; i < points.length; i++) dists.push(dists[i - 1] + haversineM(points[i - 1], points[i]));
            const totalDist = dists[dists.length - 1] || 1;
            const minE = Math.min(...elevations), maxE = Math.max(...elevations);
            const span = Math.max(1, maxE - minE);
            const pts = elevations.map((e, i) =>
                `${(dists[i] / totalDist * W).toFixed(1)},${(H - PADY - (e - minE) / span * (H - 2 * PADY)).toFixed(1)}`);
            document.getElementById('elevChart').innerHTML = `
                <svg id="elevSvg" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" class="w-full" style="height: calc(100% - 16px)">
                    <polygon points="0,${H} ${pts.join(' ')} ${W},${H}" fill="rgba(252,76,2,0.25)"></polygon>
                    <polyline points="${pts.join(' ')}" fill="none" stroke="#fc4c02" stroke-width="1.5"></polyline>
                    <line id="elevCursor" x1="0" y1="0" x2="0" y2="${H}" stroke="#ffffff" stroke-width="1" stroke-dasharray="3 3" visibility="hidden" pointer-events="none"></line>
                </svg>
                <div class="flex justify-between text-[10px] text-gray-500 font-mono px-0.5">
                    <span>${minE} m</span><span>${(totalDist / 1000).toFixed(1)} km</span><span>${maxE} m</span>
                </div>`;
            document.getElementById('elevStats').innerText =
                `↑ ${Math.round(parseFloat(elevGain) || maxE - minE)} m gain · ${minE}–${maxE} m`;
            elevSeries = { points: points, dists: dists, totalDist: totalDist };
            const svg = document.getElementById('elevSvg');
            svg.addEventListener('mousemove', moveCursor);
            svg.addEventListener('mouseleave', leaveCursor);
        }

        function openMapModal(name, polylineStr, elevGain) {
            document.getElementById('modalRouteName').innerText = name;
            document.getElementById('mapModal').classList.remove('hidden');

            const container = document.getElementById('modalMapContainer');
            if (!modalMap) {
                modalMap = L.map(container, { attributionControl: false });
                L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', { maxZoom: 19 }).addTo(modalMap);
            }
            if (modalRouteLayer) {
                modalMap.removeLayer(modalRouteLayer);
                modalRouteLayer = null;
            }
            hideElevDot();
            elevMarker = null;
            elevSeries = null;

            const points = decodePolyline(polylineStr);
            if (points.length) {
                modalRouteLayer = L.layerGroup().addTo(modalMap);
                const polylineLayer = L.polyline(points, { color: '#fc4c02', weight: 4, opacity: 0.9 }).addTo(modalRouteLayer);
                addDirectionChevrons(modalRouteLayer, points);
                modalMap.fitBounds(polylineLayer.getBounds(), { padding: [20, 20] });
            }
            const token = ++elevToken;
            if (points.length >= 2) {
                loadElevationProfile(points, elevGain, token);
            } else {
                document.getElementById('elevPanel').classList.add('hidden');
            }
            setTimeout(() => modalMap.invalidateSize(), 100);
        }

        function closeMapModal() {
            document.getElementById('mapModal').classList.add('hidden');
        }

        window.addEventListener('keydown', e => {
            if (e.key === 'Escape') closeMapModal();
        });

        document.getElementById('routeList').addEventListener('click', e => {
            const trigger = e.target.closest('.expand-map-btn, .expand-map-el');
            if (!trigger) return;
            const card = trigger.closest('.route-card');
            const name = card?.querySelector('.route-name')?.innerText?.trim() || 'Route Map';
            const polyline = card?.querySelector('[data-polyline]')?.dataset?.polyline;
            const elevation = card?.querySelector('[data-polyline]')?.dataset?.elevation;
            if (polyline) {
                openMapModal(name, polyline, elevation);
            }
        });

        // ===== Client-side filtering =====
        const ROUTES = {{ routes_data | tojson }};
        const SURFACE_LABELS = {{ surface_labels | tojson }};
        const PAGE_SIZE = 20;
        const state = {
            q: '',
            source: '{{ selected_source }}',
            surface: '{{ selected_surface }}',
            dist: {{ selected_dist_km | float }},
            maxElev: {{ selected_max_elev | float }},
            hasGeo: {{ 'true' if geo_name else 'false' }},
            shown: PAGE_SIZE,
        };

        function esc(value) {
            return String(value ?? '')
                .replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;')
                .replaceAll('"', '&quot;').replaceAll("'", '&#39;');
        }

        function surfaceMatches(route, selection) {
            if (!selection) return true;
            const pct = route.unpaved_pct;
            if (selection === 'gravel') {
                return (pct !== null && pct >= 30) || ['mixed', 'mostly_unpaved'].includes(route.surface_class);
            }
            if (selection === 'unpaved') {
                return (pct !== null && pct >= 70) || route.surface_class === 'mostly_unpaved';
            }
            if (selection === 'paved') {
                return ['paved', 'mostly_paved'].includes(route.surface_class);
            }
            return true;
        }

        function filteredRoutes() {
            const q = state.q.trim().toLowerCase();
            const list = ROUTES.filter(route => {
                if (state.source && route.source !== state.source) return false;
                if (!surfaceMatches(route, state.surface)) return false;
                if (state.dist > 0) {
                    if (route.distance_km === null || route.distance_km === undefined) return false;
                    if (route.distance_km < state.dist * 0.8 || route.distance_km > state.dist * 1.2) return false;
                }
                if (state.maxElev > 0 && route.elevation_gain > state.maxElev) return false;
                if (q) {
                    const hay = [route.name, route.description, route.city, route.state, route.country]
                        .filter(Boolean).join(' ').toLowerCase();
                    if (!hay.includes(q)) return false;
                }
                return true;
            });
            if (state.dist > 0) {
                list.sort((a, b) => Math.abs((a.distance_km ?? 0) - state.dist) - Math.abs((b.distance_km ?? 0) - state.dist));
            } else if (state.hasGeo) {
                list.sort((a, b) => (a.distance_from_search_km ?? Infinity) - (b.distance_from_search_km ?? Infinity));
            } else {
                list.sort((a, b) => (b.updated_at || '').localeCompare(a.updated_at || ''));
            }
            return list;
        }

        function renderCard(route) {
            const dist = route.distance_km !== null && route.distance_km !== undefined
                ? Number(route.distance_km).toFixed(1) : '-';
            const elev = route.elevation_gain !== null && route.elevation_gain !== undefined
                ? Math.round(route.elevation_gain) : '-';
            const unpavedBlock = route.unpaved_pct !== null && route.unpaved_pct !== undefined ? `
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Unpaved</p>
                                <p class="font-mono ${route.is_gravel ? 'text-amber-400' : 'text-gray-100'} mt-0.5">${Math.round(route.unpaved_pct)}%</p>
                            </div>` : '';
            const fromSearchBlock = route.distance_from_search_km !== null && route.distance_from_search_km !== undefined ? `
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">From Search</p>
                                <p class="font-mono text-orange-400 mt-0.5">≈ ${Number(route.distance_from_search_km).toFixed(1)} km</p>
                            </div>` : '';
            const desc = route.description ?
                `<p class="text-xs text-gray-400 mt-3 italic">"${esc(route.description.slice(0, 140))}${route.description.length > 140 ? '...' : ''}"</p>` : '';
            const expandBtn = route.polyline ? `
                            <button type="button"
                                    class="expand-map-btn text-xs bg-gray-700 hover:bg-gray-600 text-gray-200 px-2.5 py-1 rounded border border-gray-600 transition flex items-center gap-1">
                                <svg class="w-3 h-3" fill="none" stroke="currentColor" stroke-width="2" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" d="M4 8V4m0 0h4M4 4l5 5m11-1V4m0 0h-4m4 0l-5 5M4 16v4m0 0h4m-4 0l5-5m11 5l-5-5m5 5v-4m0 4h-4"></path></svg>
                                Expand Map
                            </button>` : '';
            return `
                <div class="route-card flex flex-col sm:flex-row gap-4 p-4 hover:bg-gray-700/20 transition">
                    <div class="relative route-map shrink-0 w-full sm:w-52 h-40 bg-gray-900 rounded-lg border border-gray-700 overflow-hidden ${route.polyline ? 'cursor-pointer hover:border-orange-500 transition expand-map-el' : ''}"
                         ${route.polyline ? `data-polyline="${esc(route.polyline)}"` : ''}
                         ${route.elevation_gain !== null && route.elevation_gain !== undefined ? `data-elevation="${route.elevation_gain}"` : ''}>
                        ${route.polyline ? `
                        <div class="absolute bottom-2 right-2 z-[400] bg-gray-900/80 text-orange-400 text-[10px] px-1.5 py-0.5 rounded border border-gray-600 shadow">
                            Click to expand
                        </div>` : `
                        <div class="w-full h-full flex items-center justify-center text-xs text-gray-500">No GPS data</div>
                        `}
                    </div>
                    <div class="flex-1 min-w-0">
                        <div class="flex justify-between items-start gap-2 mb-2">
                            <a href="${esc(route.external_url)}" target="_blank" class="route-name text-orange-400 hover:text-orange-300 hover:underline font-medium text-base flex items-center gap-1">
                                ${esc(route.name)}
                                <svg class="w-3.5 h-3.5 opacity-70" fill="none" stroke="currentColor" stroke-width="2" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" d="M10 6H6a2 2 0 00-2 2v10a2 2 0 002 2h10a2 2 0 002-2v-4M14 4h6m0 0v6m0-6L10 14"></path></svg>
                            </a>
                            <span class="text-xs text-gray-500 whitespace-nowrap">${esc(route.created_at_formatted)}</span>
                        </div>
                        <p class="text-xs text-gray-400 mb-3 flex items-center gap-2">
                            <span class="text-[10px] uppercase tracking-wider font-semibold px-1.5 py-0.5 rounded ${route.source === 'rwgps' ? 'bg-sky-500/20 text-sky-300 border border-sky-500/40' : 'bg-orange-500/20 text-orange-300 border border-orange-500/40'}">${esc(route.source_label)}</span>
                            ${route.surface_label ? `
                            <span class="text-[10px] uppercase tracking-wider font-semibold px-1.5 py-0.5 rounded ${route.is_gravel ? 'bg-amber-500/20 text-amber-300 border border-amber-500/40' : 'bg-gray-500/20 text-gray-300 border border-gray-500/40'}">${esc(route.surface_label)}</span>` : ''}
                            ${esc(route.type_label)}${route.location_label ? ' · ' + esc(route.location_label) : ''}
                        </p>
                        <div class="grid grid-cols-2 md:grid-cols-4 gap-x-4 gap-y-3 text-sm">
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Distance</p>
                                <p class="font-mono text-gray-100 mt-0.5">${dist} km</p>
                            </div>
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Elevation</p>
                                <p class="font-mono text-gray-100 mt-0.5">${elev} m</p>
                            </div>
                            ${unpavedBlock}
                            <div>
                                <p class="text-xs uppercase tracking-wider text-gray-500">Private</p>
                                <p class="text-gray-100 mt-0.5">${route.private ? 'Yes' : 'No'}</p>
                            </div>
                            ${fromSearchBlock}
                        </div>
                        ${desc}
                        <div class="flex flex-wrap items-center gap-3 mt-3">
                            ${expandBtn}
                            <a href="/routes/${encodeURIComponent(route.route_key)}/download" class="text-xs bg-gray-700 hover:bg-gray-600 text-gray-200 px-2.5 py-1 rounded border border-gray-600 transition flex items-center gap-1">
                                <svg class="w-3 h-3" fill="none" stroke="currentColor" stroke-width="2" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" d="M4 16v1a3 3 0 003 3h10a3 3 0 003-3v-1m-4-4l-4 4m0 0l-4-4m4 4V4"></path></svg>
                                Download GPX
                            </a>
                        </div>
                    </div>
                </div>`;
        }

        function applyFilters(resetShown = true) {
            if (resetShown) state.shown = PAGE_SIZE;
            const list = filteredRoutes();
            const visible = list.slice(0, state.shown);
            const container = document.getElementById('routeList');
            container.innerHTML = visible.length
                ? visible.map(renderCard).join('')
                : '<div class="p-8 text-center text-sm text-gray-500">No routes found. Run the routes pipelines to load your Strava and RideWithGPS routes.</div>';
            document.getElementById('resultsMeta').innerText = `${list.length} route${list.length === 1 ? '' : 's'}`;
            document.getElementById('listMeta').innerText =
                `Showing ${visible.length} of ${list.length} routes`;
            const btn = document.getElementById('showMoreBtn');
            btn.classList.toggle('hidden', visible.length >= list.length);
            syncUrl();
            observeRouteMaps();
        }

        function syncUrl() {
            const params = new URLSearchParams();
            const qBox = document.getElementById('qInput');
            if (qBox?.value.trim()) params.set('q', qBox.value.trim());
            if (state.source) params.set('source', state.source);
            if (state.surface) params.set('surface', state.surface);
            if (state.dist > 0) params.set('dist_km', String(state.dist));
            if (state.maxElev > 0) params.set('max_elev', String(state.maxElev));
            const qs = params.toString();
            history.replaceState(null, '', qs ? `?${qs}` : location.pathname);
        }

        let qTimer = null;
        document.getElementById('qInput').addEventListener('input', e => {
            clearTimeout(qTimer);
            qTimer = setTimeout(() => { state.q = e.target.value; applyFilters(); }, 250);
        });
        document.getElementById('sourceSelect').addEventListener('change', e => {
            state.source = e.target.value; applyFilters();
        });
        document.getElementById('surfaceSelect').addEventListener('change', e => {
            state.surface = e.target.value; applyFilters();
        });
        document.getElementById('distSlider').addEventListener('input', e => {
            state.dist = Number(e.target.value);
            document.getElementById('distVal').innerText = state.dist > 0 ? e.target.value : 'Any';
            applyFilters();
        });
        document.getElementById('elevSlider').addEventListener('input', e => {
            state.maxElev = Number(e.target.value);
            document.getElementById('elevVal').innerText = state.maxElev > 0 ? e.target.value : 'Any';
            applyFilters();
        });
        document.getElementById('showMoreBtn').addEventListener('click', () => {
            state.shown += PAGE_SIZE;
            applyFilters(false);
        });

        applyFilters();
    </script>
</body>
</html>
"""

def format_seconds(seconds):
    if not seconds:
        return "00:00:00"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def decode_polyline_points(polyline_str, precision=5):
    if not polyline_str or not isinstance(polyline_str, str):
        return []
    index = 0
    lat = 0
    lng = 0
    points = []
    factor = 10 ** precision
    try:
        while index < len(polyline_str):
            result = 0
            shift = 0
            while True:
                if index >= len(polyline_str):
                    break
                byte = ord(polyline_str[index]) - 63
                index += 1
                result |= (byte & 0x1F) << shift
                shift += 5
                if byte < 0x20:
                    break
            if index >= len(polyline_str):
                break
            lat += ~(result >> 1) if (result & 1) else (result >> 1)
            result = 0
            shift = 0
            while True:
                if index >= len(polyline_str):
                    break
                byte = ord(polyline_str[index]) - 63
                index += 1
                result |= (byte & 0x1F) << shift
                shift += 5
                if byte < 0x20:
                    break
            lng += ~(result >> 1) if (result & 1) else (result >> 1)
            points.append((lat / factor, lng / factor))
    except Exception:
        pass
    return points


def polyline_to_svg_points(polyline_str, width=200, height=140, pad=8):
    if not polyline_str:
        return None
    points = decode_polyline_points(polyline_str)
    if len(points) < 2:
        return None
    lats = [p[0] for p in points]
    lngs = [p[1] for p in points]
    min_lat, max_lat = min(lats), max(lats)
    min_lng, max_lng = min(lngs), max(lngs)
    span_lat = (max_lat - min_lat) or 1e-9
    span_lng = (max_lng - min_lng) or 1e-9
    scale = min((width - 2 * pad) / span_lng, (height - 2 * pad) / span_lat)
    offset_x = (width - span_lng * scale) / 2
    offset_y = (height - span_lat * scale) / 2
    return " ".join(
        f"{offset_x + (lng - min_lng) * scale:.1f},{offset_y + (max_lat - lat) * scale:.1f}"
        for lat, lng in points
    )


PLACE_ALIASES = {
    "uk": "united kingdom",
    "britain": "united kingdom",
    "great britain": "united kingdom",
    "holland": "netherlands",
}


def normalize_place_query(query):
    return PLACE_ALIASES.get(query.strip().lower(), query.strip().lower())


def area_wkt_from_bbox(bbox):
    """Turn a Nominatim boundingbox [south, north, west, east] into a polygon WKT.

    Returns None for missing or degenerate boxes so callers can fall back to a
    point match.
    """
    try:
        south, north, west, east = (float(v) for v in bbox)
    except (TypeError, ValueError):
        return None
    if east <= west or north <= south:
        return None
    if east - west < 1e-5 or north - south < 1e-5:
        return None
    return (
        f"POLYGON(({west} {south}, {east} {south}, "
        f"{east} {north}, {west} {north}, {west} {south}))"
    )


@lru_cache(maxsize=256)
def geocode_place(query):
    try:
        response = requests.get(
            NOMINATIM_SEARCH_URL,
            params={"q": query, "format": "json", "limit": 1},
            headers=NOMINATIM_HEADERS,
            timeout=5,
        )
        response.raise_for_status()
        data = response.json()
        if data:
            importance = float(data[0].get("importance", 0) or 0)
            if importance < 0.25:
                return None
            return (
                float(data[0]["lat"]),
                float(data[0]["lon"]),
                data[0].get("display_name", ""),
                data[0].get("boundingbox"),
            )
    except (requests.RequestException, ValueError, KeyError):
        pass
    return None

@app.route("/")
def index():
    selected_bike = request.args.get("bike", "")
    selected_type = request.args.get("type", "")
    selected_date_range = request.args.get("date_range", "this_month")
    selected_min_dist = request.args.get("min_dist", "0")
    exclude_commutes = request.args.get("exclude_commutes") == "on"
    page = int(request.args.get("page", 1))
    page_size = 20
    offset = (page - 1) * page_size

    bikes_query = f"SELECT DISTINCT bike FROM `{ACTIVITIES_TABLE}` WHERE bike IS NOT NULL ORDER BY bike"
    types_query = f"SELECT DISTINCT type FROM `{ACTIVITIES_TABLE}` WHERE type IS NOT NULL ORDER BY type"

    bikes = [r.bike for r in client.query(bikes_query)]
    types = [r.type for r in client.query(types_query)]

    if selected_date_range in ["this_month", "last_30"]:
        chart_mode = "weekly"
        date_trunc_unit = "WEEK"
    else:
        chart_mode = "monthly"
        date_trunc_unit = "MONTH"

    where_clauses = ["1=1"]
    query_params = []

    if selected_bike:
        where_clauses.append("bike = @bike")
        query_params.append(bigquery.ScalarQueryParameter("bike", "STRING", selected_bike))
    if selected_type:
        where_clauses.append("type = @type")
        query_params.append(bigquery.ScalarQueryParameter("type", "STRING", selected_type))
    if selected_min_dist and float(selected_min_dist) > 0:
        where_clauses.append("distance_km >= @min_dist")
        query_params.append(bigquery.ScalarQueryParameter("min_dist", "FLOAT", float(selected_min_dist)))
    if exclude_commutes:
        where_clauses.append("LOWER(name) NOT LIKE '%commute%' AND LOWER(COALESCE(description, '')) NOT LIKE '%commute%' AND LOWER(name) NOT LIKE '%to work%'")

    now = datetime.utcnow()
    if selected_date_range == "this_month":
        start_date_val = datetime(now.year, now.month, 1).strftime("%Y-%m-%d")
        where_clauses.append("start_date >= @start_date")
        query_params.append(bigquery.ScalarQueryParameter("start_date", "STRING", start_date_val))
    elif selected_date_range == "last_30":
        start_date_val = (now - timedelta(days=30)).strftime("%Y-%m-%d")
        where_clauses.append("start_date >= @start_date")
        query_params.append(bigquery.ScalarQueryParameter("start_date", "STRING", start_date_val))
    elif selected_date_range == "this_year":
        start_date_val = datetime(now.year, 1, 1).strftime("%Y-%m-%d")
        where_clauses.append("start_date >= @start_date")
        query_params.append(bigquery.ScalarQueryParameter("start_date", "STRING", start_date_val))

    where_sql = " AND ".join(where_clauses)

    metrics_query = f"""
        SELECT COUNT(*) AS total_count, SUM(distance_km) AS total_dist
        FROM `{ACTIVITIES_TABLE}`
        WHERE {where_sql}
    """
    metrics_job = client.query(metrics_query, job_config=bigquery.QueryJobConfig(query_parameters=query_params))
    metrics_result = list(metrics_job)[0]
    total_activities = metrics_result.total_count or 0
    total_distance = metrics_result.total_dist or 0
    total_pages = max(1, (total_activities + page_size - 1) // page_size)

    # Added `id` to the select list so we can construct the Strava URL link
    data_query = f"""
        SELECT
            id, start_date, name, moving_time, elapsed_time, total_elevation_gain, bike, distance_km,
            map_polyline, average_heartrate, average_watts, kudos_count, athlete_count, description, photos_json,
            (average_speed * 3.6) AS average_speed_kmh
        FROM `{ACTIVITIES_TABLE}`
        WHERE {where_sql}
        ORDER BY start_date DESC
        LIMIT {page_size} OFFSET {offset}
    """

    query_job = client.query(data_query, job_config=bigquery.QueryJobConfig(query_parameters=query_params))
    rows = []
    for row in query_job:
        row_dict = dict(row)
        row_dict["moving_time_formatted"] = format_seconds(row.moving_time)
        row_dict["elapsed_time_formatted"] = format_seconds(row.elapsed_time)
        row_dict["start_date_formatted"] = (
            row.start_date.strftime("%a %d %b %Y, %H:%M")
            if row.start_date else ""
        )
        photos = []
        raw_photos = row_dict.get("photos_json")
        if raw_photos:
            if isinstance(raw_photos, list):
                photos = raw_photos
            elif isinstance(raw_photos, str):
                try:
                    parsed = json.loads(raw_photos)
                    if isinstance(parsed, list):
                        photos = parsed
                except Exception:
                    pass
        row_dict["photos"] = photos
        rows.append(row_dict)

    chart_where = ["1=1"]
    chart_params = []
    if selected_type:
        chart_where.append("type = @type")
        chart_params.append(bigquery.ScalarQueryParameter("type", "STRING", selected_type))
    if selected_date_range in ["this_month", "last_30", "this_year"]:
        chart_where.append("start_date >= @chart_start_date")
        chart_params.append(bigquery.ScalarQueryParameter("chart_start_date", "STRING", start_date_val))
    if exclude_commutes:
        chart_where.append("LOWER(name) NOT LIKE '%commute%' AND LOWER(COALESCE(description, '')) NOT LIKE '%commute%' AND LOWER(name) NOT LIKE '%to work%'")

    chart_where_sql = " AND ".join(chart_where)
    chart_query = f"""
        SELECT
            FORMAT_DATE('%Y-%m-%d', DATE(TIMESTAMP_TRUNC(CAST(start_date AS TIMESTAMP), {date_trunc_unit}))) AS period,
            COALESCE(type, 'Unknown') AS activity_type,
            SUM(distance_km) AS total_dist
        FROM `{ACTIVITIES_TABLE}`
        WHERE {chart_where_sql}
        GROUP BY period, activity_type
        ORDER BY period ASC
    """

    chart_rows = list(client.query(chart_query, job_config=bigquery.QueryJobConfig(query_parameters=chart_params)))
    periods_set = sorted(list({r.period for r in chart_rows}))
    activity_types = sorted(list({r.activity_type for r in chart_rows}))

    palette = ['#fc4c02', '#3b82f6', '#10b981', '#f59e0b', '#8b5cf6', '#ec4899']
    datasets = []
    for i, act_type in enumerate(activity_types):
        data_points = []
        for p in periods_set:
            matched_dist = next((r.total_dist for r in chart_rows if r.period == p and r.activity_type == act_type), 0)
            data_points.append(round(matched_dist, 1))
        datasets.append({
            "label": act_type,
            "data": data_points,
            "backgroundColor": palette[i % len(palette)],
            "borderRadius": 2
        })

    chart_data = {
        "labels": periods_set,
        "datasets": datasets
    }

    return render_template_string(
        HTML_TEMPLATE,
        rows=rows,
        total_distance=total_distance,
        total_activities=total_activities,
        filter_options={"bikes": bikes, "types": types},
        selected_bike=selected_bike,
        selected_type=selected_type,
        selected_date_range=selected_date_range,
        selected_min_dist=selected_min_dist,
        exclude_commutes=exclude_commutes,
        page=page,
        total_pages=total_pages,
        chart_mode=chart_mode,
        chart_data=chart_data
    )

@app.route("/routes")
def routes():
    selected_q = request.args.get("q", "").strip()
    radius_km = int(request.args.get("radius_km", "25"))
    selected_dist_km = request.args.get("dist_km", "0")
    selected_max_elev = request.args.get("max_elev", "0")
    selected_source = request.args.get("source", "")
    if selected_source not in ("", "strava", "rwgps"):
        selected_source = ""
    selected_surface = request.args.get("surface", "")
    if selected_surface not in ("", "paved", "gravel", "unpaved"):
        selected_surface = ""

    where_clauses = ["1=1"]
    query_params = []

    geo = geocode_place(selected_q) if selected_q else None
    place_term = normalize_place_query(selected_q) if selected_q else ""
    area_wkt = area_wkt_from_bbox(geo[3]) if geo else None
    if selected_q:
        text_clause = (
            "(REGEXP_CONTAINS(LOWER(name), @pattern) "
            "OR REGEXP_CONTAINS(LOWER(COALESCE(description, '')), @pattern) "
            "OR LOWER(COALESCE(city, '')) LIKE @place_like "
            "OR LOWER(COALESCE(state, '')) LIKE @place_like "
            "OR LOWER(COALESCE(country, '')) LIKE @place_like)"
        )
        if geo:
            if area_wkt:
                geo_clause = "ST_DWITHIN(route_geog, ST_GEOGFROMTEXT(@geo_area), @radius_m)"
                query_params.append(
                    bigquery.ScalarQueryParameter("geo_area", "STRING", area_wkt)
                )
            else:
                geo_clause = "ST_DWITHIN(route_geog, ST_GEOGPOINT(@geo_lng, @geo_lat), @radius_m)"
                query_params.extend([
                    bigquery.ScalarQueryParameter("geo_lat", "FLOAT64", geo[0]),
                    bigquery.ScalarQueryParameter("geo_lng", "FLOAT64", geo[1]),
                ])
            where_clauses.append(f"({text_clause} OR {geo_clause})")
            distance_geo = (
                "ST_GEOGFROMTEXT(@geo_area)" if area_wkt else "ST_GEOGPOINT(@geo_lng, @geo_lat)"
            )
        else:
            where_clauses.append(text_clause)
            distance_geo = None
        query_params.extend([
            bigquery.ScalarQueryParameter("pattern", "STRING", re.escape(selected_q.lower())),
            bigquery.ScalarQueryParameter("place_like", "STRING", f"%{place_term}%"),
        ])
        if geo:
            query_params.append(
                bigquery.ScalarQueryParameter("radius_m", "FLOAT64", radius_km * 1000)
            )

    where_sql = " AND ".join(where_clauses)
    distance_select = f", ST_DISTANCE(route_geog, {distance_geo}) AS distance_m" if geo else ""
    order_sql = "distance_m ASC, updated_at DESC" if geo else "updated_at DESC"

    try:
        library_total = list(client.query(
            f"SELECT COUNT(*) AS c FROM `{ROUTES_TABLE}`"
        ).result())[0].c
    except Exception:
        library_total = None

    data_query = f"""
        SELECT
            route_key, id, name, description, type, distance_km, elevation_gain,
            polyline, city, state, country, private, created_at, updated_at,
            source, type_label, external_url, surface_class, unpaved_pct{distance_select}
        FROM `{ROUTES_TABLE}`
        WHERE {where_sql}
        ORDER BY {order_sql}
    """

    route_type_labels = {1: "Ride", 2: "Run"}
    rows = []
    for row in client.query(data_query, job_config=bigquery.QueryJobConfig(query_parameters=query_params)):
        row_dict = dict(row)
        row_dict["route_key"] = row.route_key
        row_dict["updated_at"] = row.updated_at.isoformat() if row.updated_at else ""
        row_dict["type_label"] = (
            row.type_label
            or route_type_labels.get(row.type, f"Type {row.type}" if row.type else "Route")
        )
        row_dict["source_label"] = "RideWithGPS" if row.source == "rwgps" else "Strava"
        location_parts = [p for p in [row.city, row.country] if p]
        row_dict["location_label"] = ", ".join(location_parts)
        row_dict["created_at_formatted"] = (
            row.created_at.strftime("%b %Y") if row.created_at else ""
        )
        row_dict["surface_label"] = SURFACE_CLASS_LABELS.get(row.surface_class)
        row_dict["is_gravel"] = (
            (row.unpaved_pct is not None and row.unpaved_pct >= 30)
            or row.surface_class in ("mixed", "mostly_unpaved")
        )
        row_dict["distance_from_search_km"] = (
            row.distance_m / 1000 if geo and row.distance_m is not None else None
        )
        rows.append(row_dict)

    return render_template_string(
        ROUTES_TEMPLATE,
        routes_data=rows,
        total_routes=len(rows),
        library_total=library_total,
        surface_labels=SURFACE_CLASS_LABELS,
        selected_q=selected_q,
        radius_km=radius_km,
        selected_dist_km=selected_dist_km,
        selected_max_elev=selected_max_elev,
        selected_source=selected_source,
        selected_surface=selected_surface,
        geo_name=geo[2] if geo else None,
    )

@app.route("/routes/<path:route_key>/download")
def download_route_gpx(route_key):
    query = f"""
        SELECT name, polyline, coords_json
        FROM `{ROUTES_TABLE}`
        WHERE route_key = @route_key
        LIMIT 1
    """
    params = [bigquery.ScalarQueryParameter("route_key", "STRING", route_key)]
    results = list(client.query(query, job_config=bigquery.QueryJobConfig(query_parameters=params)))
    if not results:
        return "Route not found", 404
    row = results[0]
    route_name = row.name or "route"
    safe_name = "".join(c if c.isalnum() else "_" for c in route_name)

    points = []
    if row.coords_json:
        try:
            coords = json.loads(row.coords_json)
            for pt in coords:
                if isinstance(pt, list) and len(pt) >= 2:
                    points.append((float(pt[0]), float(pt[1])))
        except Exception:
            pass
    if not points and row.polyline:
        points = decode_polyline_points(row.polyline)

    gpx_lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<gpx version="1.1" creator="stravia" xmlns="http://www.topografix.com/GPX/1/1">',
        f'  <metadata><name>{xml_escape(route_name)}</name></metadata>',
        '  <trk>',
        f'    <name>{xml_escape(route_name)}</name>',
        '    <trkseg>'
    ]
    for lat, lon in points:
        gpx_lines.append(f'      <trkpt lat="{lat}" lon="{lon}"></trkpt>')
    gpx_lines.extend([
        '    </trkseg>',
        '  </trk>',
        '</gpx>'
    ])
    gpx_xml = "\n".join(gpx_lines)
    return Response(
        gpx_xml,
        mimetype="application/gpx+xml",
        headers={"Content-Disposition": f'attachment; filename="{safe_name}.gpx"'}
    )

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port)
