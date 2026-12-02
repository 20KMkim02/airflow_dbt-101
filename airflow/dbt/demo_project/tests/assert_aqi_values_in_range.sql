-- คืนแถวที่ค่ามลพิษเป็นไปไม่ได้: ติดลบ หรือ AQI เกินสเกล 0-500
select *
from {{ ref('stg_open_meteo__air_quality_hourly') }}
where pm2_5 < 0
   or pm10 < 0
   or us_aqi not between 0 and 500
