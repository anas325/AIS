"""Bronze -> silver transformations as pure DataFrame functions (no I/O, no UDFs).

Kept free of Python UDFs so executors need nothing beyond Spark itself, and kept
Python 3.8 compatible because the compose Spark image ships Python 3.8.

AIS conventions handled here (ITU-R M.1371): "not available" sentinel values are turned
into nulls (SOG 102.3, COG 360, heading 511, rate of turn -128, nav status 15) and text
fields drop the "@" padding AIS uses for blanks.
"""
from __future__ import annotations

from typing import Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import Window

POSITION_TYPES = (
    "PositionReport",
    "StandardClassBPositionReport",
    "ExtendedClassBPositionReport",
)
STATIC_TYPES = ("ShipStaticData", "StaticDataReport")
HANDLED_TYPES = POSITION_TYPES + STATIC_TYPES

# Ship MMSIs are 9 digits starting with a MID of 200-799. Everything else (base stations,
# SAR aircraft, AtoN, AIS-SART, test values) is quarantined rather than treated as a vessel.
MMSI_MIN, MMSI_MAX = 200000000, 799999999


# --------------------------------------------------------------------------- JSON schemas
def _struct(**fields: T.DataType) -> T.StructType:
    return T.StructType([T.StructField(k, v) for k, v in fields.items()])


_S, _I, _L, _D, _B = (
    T.StringType(),
    T.IntegerType(),
    T.LongType(),
    T.DoubleType(),
    T.BooleanType(),
)
_DIMENSION = _struct(A=_I, B=_I, C=_I, D=_I)
_POSITION_COMMON = dict(
    Sog=_D, Cog=_D, Latitude=_D, Longitude=_D, TrueHeading=_I, Timestamp=_I, PositionAccuracy=_B
)

AIS_ENVELOPE = _struct(
    MessageType=_S,
    MetaData=_struct(MMSI=_L, ShipName=_S, latitude=_D, longitude=_D, time_utc=_S),
    Message=_struct(
        PositionReport=_struct(**_POSITION_COMMON, NavigationalStatus=_I, RateOfTurn=_I),
        StandardClassBPositionReport=_struct(**_POSITION_COMMON),
        ExtendedClassBPositionReport=_struct(**_POSITION_COMMON),
        ShipStaticData=_struct(
            Name=_S,
            CallSign=_S,
            ImoNumber=_L,
            Type=_I,
            Dimension=_DIMENSION,
            MaximumStaticDraught=_D,
            Destination=_S,
            Eta=_struct(Month=_I, Day=_I, Hour=_I, Minute=_I),
        ),
        StaticDataReport=_struct(
            PartNumber=_B,
            ReportA=_struct(Name=_S),
            ReportB=_struct(CallSign=_S, ShipType=_I, Dimension=_DIMENSION),
        ),
    ),
)


# --------------------------------------------------------------------------- helpers
def clean_text(c: Column) -> Column:
    """Trim, replace AIS '@' blank padding, and turn empty strings into null."""
    t = F.trim(F.regexp_replace(c, "@+", " "))
    return F.when(F.length(t) > 0, t)


def parse_time_utc(c: Column) -> Column:
    """aisstream time_utc looks like '2026-11-14 12:41:10.366271697 +0000 UTC'; keep micros."""
    return F.regexp_extract(
        c, r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?)", 1
    ).cast("timestamp")


def _positive(c: Column) -> Column:
    """0 means 'unknown' for AIS dimensions and depths."""
    return F.when(c > 0, c)


_PROVENANCE = ("kafka_topic", "kafka_partition", "kafka_offset", "bronze_ingested_at")


def parse_ais(bronze: DataFrame) -> DataFrame:
    """ais_raw -> provenance + payload + parsed envelope struct `j` (null if unparseable)."""
    return bronze.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        F.col("ingested_at").alias("bronze_ingested_at"),
        "payload",
        F.from_json("payload", AIS_ENVELOPE).alias("j"),
    )


def _mmsi_ok(mmsi: Column) -> Column:
    return F.coalesce(mmsi.between(MMSI_MIN, MMSI_MAX), F.lit(False))


def _reject_columns(df: DataFrame) -> DataFrame:
    return df.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "message_type",
        "reason",
        "payload",
        "bronze_ingested_at",
        F.to_date("bronze_ingested_at").alias("rejected_date"),
    )


# --------------------------------------------------------------------------- positions
def _position_frame(parsed: DataFrame, message_type: str) -> DataFrame:
    m = F.col("j.Message." + message_type)
    meta = F.col("j.MetaData")
    class_a = message_type == "PositionReport"
    return parsed.where(F.col("j.MessageType") == message_type).select(
        *_PROVENANCE,
        "payload",
        meta["MMSI"].alias("mmsi"),
        F.lit(message_type).alias("message_type"),
        clean_text(meta["ShipName"]).alias("ship_name"),
        parse_time_utc(meta["time_utc"]).alias("event_ts"),
        F.coalesce(m["Latitude"], meta["latitude"]).alias("lat"),
        F.coalesce(m["Longitude"], meta["longitude"]).alias("lon"),
        m["Sog"].alias("sog"),
        m["Cog"].alias("cog"),
        m["TrueHeading"].alias("heading"),
        (m["NavigationalStatus"] if class_a else F.lit(None).cast("int")).alias("nav_status"),
        (m["RateOfTurn"] if class_a else F.lit(None).cast("int")).alias("rot"),
        m["PositionAccuracy"].alias("position_accuracy"),
        m["Timestamp"].alias("report_second"),
    )


def positions(parsed: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Typed, cleaned position reports plus rejects (reason in invalid_mmsi,
    missing_event_time, invalid_position)."""
    raw = None
    for mt in POSITION_TYPES:
        frame = _position_frame(parsed, mt)
        raw = frame if raw is None else raw.unionByName(frame)

    lat, lon = F.col("lat"), F.col("lon")
    position_ok = F.coalesce(
        lat.between(-90, 90) & lon.between(-180, 180) & ~((lat == 0) & (lon == 0)),
        F.lit(False),
    )
    flagged = raw.withColumn(
        "reason",
        F.when(~_mmsi_ok(F.col("mmsi")), "invalid_mmsi")
        .when(F.col("event_ts").isNull(), "missing_event_time")
        .when(~position_ok, "invalid_position"),
    )

    sog, cog, heading, status, rot = (F.col(c) for c in ("sog", "cog", "heading", "nav_status", "rot"))
    valid = flagged.where(F.col("reason").isNull()).select(
        "mmsi",
        "message_type",
        "event_ts",
        F.to_date("event_ts").alias("event_date"),
        "lat",
        "lon",
        F.when((sog >= 0) & (sog < 102.3), sog).alias("sog_knots"),
        F.when((cog >= 0) & (cog < 360), cog).alias("cog_deg"),
        F.when((heading >= 0) & (heading <= 359), heading).alias("heading_deg"),
        F.when((status >= 0) & (status <= 14), status).alias("nav_status"),
        F.when(rot.between(-127, 127), rot).alias("rate_of_turn"),
        "position_accuracy",
        F.when(F.col("report_second").between(0, 59), F.col("report_second")).alias("report_second"),
        "ship_name",
        *_PROVENANCE,
    )
    rejects = _reject_columns(flagged.where(F.col("reason").isNotNull()))
    return valid, rejects


# --------------------------------------------------------------------------- static data
def _eta(eta: Column) -> Column:
    ok = (
        eta["Month"].between(1, 12)
        & eta["Day"].between(1, 31)
        & eta["Hour"].between(0, 23)
        & eta["Minute"].between(0, 59)
    )
    return F.when(
        ok,
        F.format_string("%02d-%02d %02d:%02d", eta["Month"], eta["Day"], eta["Hour"], eta["Minute"]),
    )


def _static_frame(parsed: DataFrame, message_type: str) -> DataFrame:
    m = F.col("j.Message." + message_type)
    meta = F.col("j.MetaData")
    base = parsed.where(F.col("j.MessageType") == message_type)
    common = (*_PROVENANCE, "payload", meta["MMSI"].alias("mmsi"), F.lit(message_type).alias("message_type"),
              parse_time_utc(meta["time_utc"]).alias("event_ts"))
    null_s, null_i = F.lit(None).cast("string"), F.lit(None).cast("int")

    if message_type == "ShipStaticData":
        dim = m["Dimension"]
        return base.select(
            *common,
            clean_text(m["Name"]).alias("name"),
            clean_text(m["CallSign"]).alias("call_sign"),
            F.when(m["ImoNumber"].between(1000000, 9999999), m["ImoNumber"]).alias("imo"),
            F.when(m["Type"].between(1, 99), m["Type"]).alias("ship_type"),
            _positive(dim["A"] + dim["B"]).alias("length_m"),
            _positive(dim["C"] + dim["D"]).alias("beam_m"),
            _positive(m["MaximumStaticDraught"]).alias("draught_m"),
            clean_text(m["Destination"]).alias("destination"),
            _eta(m["Eta"]).alias("eta"),
            null_s.alias("static_part"),
        )

    # StaticDataReport (class B, message 24): part A carries the name, part B the rest.
    dim = m["ReportB"]["Dimension"]
    return base.select(
        *common,
        clean_text(m["ReportA"]["Name"]).alias("name"),
        clean_text(m["ReportB"]["CallSign"]).alias("call_sign"),
        F.lit(None).cast("long").alias("imo"),
        F.when(m["ReportB"]["ShipType"].between(1, 99), m["ReportB"]["ShipType"]).alias("ship_type"),
        _positive(dim["A"] + dim["B"]).alias("length_m"),
        _positive(dim["C"] + dim["D"]).alias("beam_m"),
        F.lit(None).cast("double").alias("draught_m"),
        null_s.alias("destination"),
        null_s.alias("eta"),
        F.when(m["PartNumber"], F.lit("B")).otherwise(F.lit("A")).alias("static_part"),
    )


def static_data(parsed: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Typed vessel static/voyage events plus rejects. One row per message; fields a message
    does not carry are null (class B part A has only a name), so downstream takes the latest
    non-null per MMSI."""
    raw = None
    for mt in STATIC_TYPES:
        frame = _static_frame(parsed, mt)
        raw = frame if raw is None else raw.unionByName(frame)

    flagged = raw.withColumn(
        "reason",
        F.when(~_mmsi_ok(F.col("mmsi")), "invalid_mmsi").when(
            F.col("event_ts").isNull(), "missing_event_time"
        ),
    )
    valid = flagged.where(F.col("reason").isNull()).select(
        "mmsi",
        "message_type",
        "static_part",
        "event_ts",
        F.to_date("event_ts").alias("event_date"),
        "name",
        "call_sign",
        "imo",
        "ship_type",
        "length_m",
        "beam_m",
        "draught_m",
        "destination",
        "eta",
        *_PROVENANCE,
    )
    return valid, _reject_columns(flagged.where(F.col("reason").isNotNull()))


def unparseable(parsed: DataFrame) -> DataFrame:
    """Payloads that are not JSON, or are JSON without a MessageType.

    from_json does not return null for malformed input, it returns a struct of nulls, so the
    test has to be on MessageType rather than on the struct itself.
    """
    return _reject_columns(
        parsed.where(F.col("j.MessageType").isNull()).select(
            *_PROVENANCE,
            "payload",
            F.lit(None).cast("string").alias("message_type"),
            F.lit("unparseable_json").alias("reason"),
        )
    )


def unhandled_counts(parsed: DataFrame) -> DataFrame:
    """Message types we do not model yet (e.g. SubscriptionConfirmation), with counts."""
    return (
        parsed.where(F.col("j.MessageType").isNotNull() & ~F.col("j.MessageType").isin(*HANDLED_TYPES))
        .groupBy(F.col("j.MessageType").alias("message_type"))
        .count()
    )


# --------------------------------------------------------------------------- reference data
def _wpi_schema() -> T.StructType:
    return _struct(
        OBJECTID=_L,
        World_Port_Index_Number=_D,
        Main_Port_Name=_S,
        Alternate_Port_Name=_S,
        UN_LOCODE=_S,
        Country_Code=_S,  # holds the country *name* in this source
        Region_Name=_S,
        World_Water_Body=_S,
        Harbor_Size=_S,
        Harbor_Type=_S,
        Harbor_Use=_S,
        Channel_Depth__m_=_D,
        Anchorage_Depth__m_=_D,
        Cargo_Pier_Depth__m_=_D,
        Maximum_Vessel_Length__m_=_D,
        Maximum_Vessel_Beam__m_=_D,
        Maximum_Vessel_Draft__m_=_D,
        Tidal_Range__m_=_D,
        Pilotage___Compulsory=_S,
        Vessel_Traffic_Service=_S,
        Facilities___Container=_S,
        Facilities___Oil_Terminal=_S,
        Facilities___LNG_Terminal=_S,
        Latitude=_D,
        Longitude=_D,
    )


def _known(c: Column) -> Column:
    """The source uses the literal 'Unknown' for missing categorical values. Boolean
    flags built from this are true/false when the source says Yes/No and null when unknown."""
    t = F.trim(c)
    return F.when((F.length(t) > 0) & (F.lower(t) != "unknown"), t)


def ports(wpi_latest: DataFrame) -> DataFrame:
    """Latest ports_wpi snapshot (bronze batch shape) -> one typed row per port_id."""
    p = F.from_json("payload", _wpi_schema()).alias("p")
    flat = wpi_latest.select(p).select("p.*")
    typed = flat.select(
        F.col("World_Port_Index_Number").cast("long").alias("port_id"),
        clean_text(F.col("Main_Port_Name")).alias("name"),
        clean_text(F.col("Alternate_Port_Name")).alias("alt_name"),
        F.upper(F.regexp_replace(F.col("UN_LOCODE"), r"\s+", "")).alias("unlocode"),
        clean_text(F.col("Country_Code")).alias("country_name"),
        clean_text(F.col("Region_Name")).alias("region_name"),
        clean_text(F.col("World_Water_Body")).alias("water_body"),
        _known(F.col("Harbor_Size")).alias("harbor_size"),
        _known(F.col("Harbor_Type")).alias("harbor_type"),
        _known(F.col("Harbor_Use")).alias("harbor_use"),
        _positive(F.col("Channel_Depth__m_")).alias("channel_depth_m"),
        _positive(F.col("Anchorage_Depth__m_")).alias("anchorage_depth_m"),
        _positive(F.col("Cargo_Pier_Depth__m_")).alias("cargo_pier_depth_m"),
        _positive(F.col("Maximum_Vessel_Length__m_")).alias("max_vessel_length_m"),
        _positive(F.col("Maximum_Vessel_Beam__m_")).alias("max_vessel_beam_m"),
        _positive(F.col("Maximum_Vessel_Draft__m_")).alias("max_vessel_draft_m"),
        F.col("Tidal_Range__m_").alias("tidal_range_m"),
        (_known(F.col("Pilotage___Compulsory")) == "Yes").alias("pilotage_compulsory"),
        (_known(F.col("Vessel_Traffic_Service")) == "Yes").alias("has_vts"),
        (_known(F.col("Facilities___Container")) == "Yes").alias("has_container_facility"),
        (_known(F.col("Facilities___Oil_Terminal")) == "Yes").alias("has_oil_terminal"),
        (_known(F.col("Facilities___LNG_Terminal")) == "Yes").alias("has_lng_terminal"),
        F.col("Latitude").alias("lat"),
        F.col("Longitude").alias("lon"),
        F.col("OBJECTID").alias("source_objectid"),
    )
    # The source repeats a few port numbers; keep the first record per port_id.
    w = F.row_number().over(Window.partitionBy("port_id").orderBy("source_objectid"))
    return (
        typed.where(F.col("port_id").isNotNull() & F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180))
        .withColumn("_rn", w)
        .where(F.col("_rn") == 1)
        .drop("_rn", "source_objectid")
    )


_LOCODE_SCHEMA = _struct(
    Country=_S,
    Location=_S,
    Name=_S,
    NameWoDiacritics=_S,
    Subdivision=_S,
    Status=_S,
    Function=_S,
    IATA=_S,
    Coordinates=_S,
    Remarks=_S,
)

# UN/LOCODE coordinates look like '4715N 01614E' (DDMM[N|S] DDDMM[E|W]).
_COORD_RE = r"^(\d{2})(\d{2})([NS]) (\d{3})(\d{2})([EW])$"


def locodes(locode_latest: DataFrame) -> DataFrame:
    """Latest ports_unlocode snapshot -> typed UN/LOCODE table (country header rows dropped)."""
    flat = locode_latest.select(F.from_json("payload", _LOCODE_SCHEMA).alias("p")).select("p.*")
    c = F.col("Coordinates")

    def part(i: int) -> Column:
        return F.regexp_extract(c, _COORD_RE, i)

    lat = F.when(
        part(1) != "",
        (part(1).cast("int") + part(2).cast("int") / 60.0) * F.when(part(3) == "S", -1).otherwise(1),
    )
    lon = F.when(
        part(4) != "",
        (part(4).cast("int") + part(5).cast("int") / 60.0) * F.when(part(6) == "W", -1).otherwise(1),
    )

    def fn(position: int, code: str) -> Column:
        return F.substring(F.col("Function"), position, 1) == F.lit(code)

    out = flat.where(F.length(F.trim(F.col("Location"))) == 3).select(
        F.concat(F.col("Country"), F.col("Location")).alias("locode"),
        F.col("Country").alias("country_code"),
        F.col("Location").alias("location_code"),
        clean_text(F.col("Name")).alias("name"),
        clean_text(F.col("NameWoDiacritics")).alias("name_ascii"),
        clean_text(F.col("Subdivision")).alias("subdivision"),
        clean_text(F.col("Status")).alias("status"),
        fn(1, "1").alias("is_port"),
        fn(2, "2").alias("is_rail"),
        fn(3, "3").alias("is_road"),
        fn(4, "4").alias("is_airport"),
        fn(5, "5").alias("is_postal"),
        fn(6, "6").alias("is_multimodal"),
        fn(7, "7").alias("is_fixed_transport"),
        fn(8, "B").alias("is_border_crossing"),
        clean_text(F.col("IATA")).alias("iata"),
        lat.alias("lat"),
        lon.alias("lon"),
    )
    return out.dropDuplicates(["locode"])


_WEATHER_MEASURES = (
    ("wave_height", "wave_height_m"),
    ("wave_direction", "wave_direction_deg"),
    ("wave_period", "wave_period_s"),
    ("swell_wave_height", "swell_height_m"),
    ("swell_wave_direction", "swell_direction_deg"),
    ("swell_wave_period", "swell_period_s"),
    ("wind_wave_height", "wind_wave_height_m"),
    ("ocean_current_velocity", "current_speed_kmh"),
    ("ocean_current_direction", "current_direction_deg"),
    ("sea_surface_temperature", "sea_surface_temp_c"),
)


def _weather_schema() -> T.StructType:
    arr = T.ArrayType(_D)
    hourly = _struct(time=T.ArrayType(_S), **{src: arr for src, _ in _WEATHER_MEASURES})
    return _struct(
        location_id=_S,
        requested=_struct(latitude=_D, longitude=_D),
        response=_struct(latitude=_D, longitude=_D, hourly=hourly),
    )


def weather_hourly(weather: DataFrame) -> DataFrame:
    """weather_marine snapshots (bronze batch shape, with fetched_at) -> one row per
    port x valid hour x forecast issue time. Hours where every measure is null (inland
    locations with no marine grid cell) are dropped."""
    j = weather.select(
        F.col("fetched_at").alias("forecast_issued_at"),
        F.from_json("payload", _weather_schema()).alias("p"),
    )
    zipped = F.arrays_zip(
        F.col("p.response.hourly.time").alias("time"),
        *[F.col("p.response.hourly." + src).alias(src) for src, _ in _WEATHER_MEASURES],
    )
    rows = j.select(
        "forecast_issued_at",
        F.col("p.location_id").cast("long").alias("port_id"),
        F.col("p.requested.latitude").alias("requested_lat"),
        F.col("p.requested.longitude").alias("requested_lon"),
        F.col("p.response.latitude").alias("grid_lat"),
        F.col("p.response.longitude").alias("grid_lon"),
        F.explode(zipped).alias("h"),
    )
    out = rows.select(
        "port_id",
        F.col("h.time").cast("timestamp").alias("valid_time"),
        "forecast_issued_at",
        F.to_date("forecast_issued_at").alias("forecast_date"),
        ((F.unix_timestamp(F.col("h.time").cast("timestamp")) - F.unix_timestamp("forecast_issued_at")) / 3600)
        .cast("int")
        .alias("lead_hours"),
        *[F.col("h." + src).alias(dst) for src, dst in _WEATHER_MEASURES],
        "requested_lat",
        "requested_lon",
        "grid_lat",
        "grid_lon",
    )
    any_value = F.coalesce(*[F.col(dst) for _, dst in _WEATHER_MEASURES])
    return out.where(F.col("port_id").isNotNull() & F.col("valid_time").isNotNull() & any_value.isNotNull())
