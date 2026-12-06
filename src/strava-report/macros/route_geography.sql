{% macro route_geog_from_coords(coords_column) %}
case
  when {{ coords_column }} is not null
    and array_length(json_extract_array({{ coords_column }})) >= 2
  then st_geogfromtext(concat(
    'LINESTRING(',
    (
      select string_agg(
        concat(
          format('%.6f', cast(json_value(point, '$[1]') as float64)),
          ' ',
          format('%.6f', cast(json_value(point, '$[0]') as float64))
        ),
        ', ' order by point_offset
      )
      from unnest(json_extract_array({{ coords_column }})) as point with offset as point_offset
    ),
    ')'
  ))
  else null
end
{% endmacro %}
