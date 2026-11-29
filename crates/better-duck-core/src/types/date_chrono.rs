//! [`DuckDialect`] implementations for chrono types using the `duckdb_value` API.
//!
//! These conversions operate on `duckdb_value` heap objects created by
//! `duckdb_create_date` / `duckdb_create_time` / etc.  They are **not** used when
//! reading values from data chunk vectors; for that path see
//! `DuckValue::from_duckdb_vec` (see `value.rs`).

use super::*;
use crate::error::DuckDBConversionError;
use crate::types::appendable::AppendAble;
use crate::{
    ffi::{
        duckdb_create_date, duckdb_create_interval, duckdb_create_logical_type, duckdb_create_time,
        duckdb_create_time_ns, duckdb_create_time_tz_value, duckdb_create_timestamp,
        duckdb_create_timestamp_ms, duckdb_create_timestamp_ns, duckdb_create_timestamp_s,
        duckdb_create_timestamp_tz, duckdb_date, duckdb_from_date, duckdb_from_time_tz,
        duckdb_interval, duckdb_logical_type, duckdb_time, duckdb_time_ns, duckdb_time_tz,
        duckdb_timestamp, duckdb_timestamp_ms, duckdb_timestamp_ns, duckdb_timestamp_s,
        duckdb_value, DUCKDB_TYPE_DUCKDB_TYPE_DATE, DUCKDB_TYPE_DUCKDB_TYPE_INTERVAL,
        DUCKDB_TYPE_DUCKDB_TYPE_TIME, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP,
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_MS, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_NS,
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_S, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ,
        DUCKDB_TYPE_DUCKDB_TYPE_TIME_NS, DUCKDB_TYPE_DUCKDB_TYPE_TIME_TZ,
    },
    impl_appendable_via_to_duck_native,
};
// The duckdb_get_* and duckdb_destroy_value functions are only needed in tests to extract
// raw structs from a duckdb_value for round-trip testing (from_duck now takes the raw
// struct directly, so no getter is needed in production paths).
#[cfg(test)]
use crate::ffi::{
    duckdb_destroy_value, duckdb_get_date, duckdb_get_interval, duckdb_get_time,
    duckdb_get_time_ns, duckdb_get_time_tz, duckdb_get_timestamp, duckdb_get_timestamp_ms,
    duckdb_get_timestamp_ns, duckdb_get_timestamp_s, duckdb_get_timestamp_tz,
};
use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc};

/*
 * Simple scalar types
 */

impl DuckDialect<duckdb_interval> for Duration {
    fn from_duck(value: duckdb_interval) -> Result<Self, DuckDBConversionError> {
        let total_days = value.months as i64 * 30 + value.days as i64;
        let total_micros = total_days * 86_400_000_000 + value.micros;
        Ok(Duration::microseconds(total_micros))
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let micros = self.num_microseconds().unwrap_or(0);
        let interval = duckdb_interval { months: 0, days: 0, micros };
        // SAFETY: `interval` is a fully initialized `duckdb_interval` value.
        Ok(unsafe { duckdb_create_interval(interval) })
    }
}

impl DuckDialect<duckdb_date> for NaiveDate {
    fn from_duck(value: duckdb_date) -> Result<Self, DuckDBConversionError> {
        // SAFETY: `duckdb_from_date` decomposes a `duckdb_date` using only integer arithmetic.
        let parts = unsafe { duckdb_from_date(value) };
        NaiveDate::from_ymd_opt(parts.year, parts.month as u32, parts.day as u32)
            .ok_or_else(|| DuckDBConversionError::ConversionError("Invalid date".to_string()))
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let days = self.num_days_from_ce() - 719_163;
        let raw_date = duckdb_date { days };
        // SAFETY: `raw_date` is a fully initialized `duckdb_date` value.
        Ok(unsafe { duckdb_create_date(raw_date) })
    }
}

impl DuckDialect<duckdb_time> for NaiveTime {
    fn from_duck(value: duckdb_time) -> Result<Self, DuckDBConversionError> {
        NaiveTime::from_num_seconds_from_midnight_opt(
            (value.micros / 1_000_000) as u32,
            ((value.micros % 1_000_000) * 1_000) as u32,
        )
        .ok_or_else(|| DuckDBConversionError::ConversionError("Invalid time".to_string()))
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let micros = (self.num_seconds_from_midnight() as i64) * 1_000_000
            + (self.nanosecond() as i64) / 1_000;
        let raw_time = duckdb_time { micros };
        // SAFETY: `raw_time` is a fully initialized `duckdb_time` value.
        Ok(unsafe { duckdb_create_time(raw_time) })
    }
}

impl DuckDialect<duckdb_timestamp> for NaiveDateTime {
    fn from_duck(value: duckdb_timestamp) -> Result<Self, DuckDBConversionError> {
        let micros = value.micros;
        DateTime::<Utc>::from_timestamp_micros(micros).map(|dt| dt.naive_utc()).ok_or_else(|| {
            DuckDBConversionError::ConversionError(format!("timestamp {micros}µs out of range"))
        })
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let micros = self.and_utc().timestamp() * 1_000_000
            + (self.and_utc().timestamp_subsec_micros() as i64);
        let raw_ts = duckdb_timestamp { micros };
        // SAFETY: `raw_ts` is a fully initialized `duckdb_timestamp` value.
        Ok(unsafe { duckdb_create_timestamp(raw_ts) })
    }
}

// Precision-specific timestamp wrappers

/// A [`NaiveDateTime`] that maps to DuckDB's **second**-precision timestamp (`TIMESTAMP_S`).
///
/// Use `TimestampS::from_duck` / `TimestampS::to_duck` when reading or writing values from
/// a `DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_S` column via the `duckdb_value` API.
/// Use `TimestampS::from_raw_secs` when reading from a data chunk vector.
pub struct TimestampS(pub NaiveDateTime);

impl DuckDialect<duckdb_timestamp_s> for TimestampS {
    fn from_duck(value: duckdb_timestamp_s) -> Result<Self, DuckDBConversionError> {
        let seconds = value.seconds;
        DateTime::<Utc>::from_timestamp_secs(seconds)
            .map(|dt| dt.naive_utc())
            .ok_or_else(|| {
                DuckDBConversionError::ConversionError(format!("timestamp {seconds}s out of range"))
            })
            .map(TimestampS)
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let secs = self.0.and_utc().timestamp();
        let raw = duckdb_timestamp_s { seconds: secs };
        // SAFETY: `raw` is a fully initialized `duckdb_timestamp_s` value.
        Ok(unsafe { duckdb_create_timestamp_s(raw) })
    }
}

impl TimestampS {
    /// Convert a raw seconds-since-epoch value (as stored in a chunk vector) to `TimestampS`.
    ///
    /// Creates a genuine `duckdb_value` internally so the full `duckdb_get_timestamp_s`
    /// conversion path is exercised, then destroys it.
    ///
    /// # Errors
    ///
    /// Returns `DuckDBConversionError` if the timestamp is out of the representable range.
    pub fn from_raw_secs(secs: i64) -> Result<Self, DuckDBConversionError> {
        Self::from_duck(duckdb_timestamp_s { seconds: secs })
    }
}

/// A [`NaiveDateTime`] that maps to DuckDB's **millisecond**-precision timestamp
/// (`TIMESTAMP_MS`).
pub struct TimestampMs(pub NaiveDateTime);

impl DuckDialect<duckdb_timestamp_ms> for TimestampMs {
    fn from_duck(value: duckdb_timestamp_ms) -> Result<Self, DuckDBConversionError> {
        let millis = value.millis;
        DateTime::<Utc>::from_timestamp_millis(millis)
            .map(|dt| dt.naive_utc())
            .ok_or_else(|| {
                DuckDBConversionError::ConversionError(format!("timestamp {millis}ms out of range"))
            })
            .map(TimestampMs)
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let millis = self.0.and_utc().timestamp() * 1_000
            + self.0.and_utc().timestamp_subsec_millis() as i64;
        let raw = duckdb_timestamp_ms { millis };
        // SAFETY: `raw` is a fully initialized `duckdb_timestamp_ms` value.
        Ok(unsafe { duckdb_create_timestamp_ms(raw) })
    }
}

impl TimestampMs {
    /// Convert a raw milliseconds-since-epoch value (as stored in a chunk vector) to
    /// `TimestampMs`.
    ///
    /// # Errors
    ///
    /// Returns `DuckDBConversionError` if the timestamp is out of the representable range.
    pub fn from_raw_millis(millis: i64) -> Result<Self, DuckDBConversionError> {
        Self::from_duck(duckdb_timestamp_ms { millis })
    }
}

/// A [`NaiveDateTime`] that maps to DuckDB's **nanosecond**-precision timestamp
/// (`TIMESTAMP_NS`).
///
/// Unlike the other timestamp wrappers, this type preserves full nanosecond precision because
/// `chrono::NaiveTime` stores sub-second time as nanoseconds internally.
pub struct TimestampNs(pub NaiveDateTime);

impl DuckDialect<duckdb_timestamp_ns> for TimestampNs {
    fn from_duck(value: duckdb_timestamp_ns) -> Result<Self, DuckDBConversionError> {
        // Use the nanos helper (NOT the micros helper) so no precision is lost.
        Ok(TimestampNs(DateTime::<Utc>::from_timestamp_nanos(value.nanos).naive_utc()))
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let nanos = self.0.and_utc().timestamp_nanos_opt().ok_or_else(|| {
            DuckDBConversionError::ConversionError(
                "timestamp out of range for nanosecond i64 representation".to_owned(),
            )
        })?;
        let raw = duckdb_timestamp_ns { nanos };
        // SAFETY: `raw` is a fully initialized `duckdb_timestamp_ns` value.
        Ok(unsafe { duckdb_create_timestamp_ns(raw) })
    }
}

impl TimestampNs {
    /// Convert a raw nanoseconds-since-epoch value (as stored in a chunk vector) to
    /// `TimestampNs` with **full nanosecond precision**.
    ///
    /// # Errors
    ///
    /// Returns `DuckDBConversionError` if the timestamp is out of the representable range.
    pub fn from_raw_nanos(nanos: i64) -> Result<Self, DuckDBConversionError> {
        Self::from_duck(duckdb_timestamp_ns { nanos })
    }
}

// Timezone-aware timestamp

/// A [`DateTime<Utc>`] that maps to DuckDB's `TIMESTAMP WITH TIME ZONE` (`TIMESTAMP_TZ`).
///
/// DuckDB stores `TIMESTAMP_TZ` as UTC microseconds-since-epoch (identical wire format to
/// `TIMESTAMP`).  This wrapper carries chrono's `Utc` zone marker so callers can
/// distinguish it from naive timestamps at the type level.
pub struct TimestampTz(pub DateTime<Utc>);

impl DuckDialect<duckdb_timestamp> for TimestampTz {
    fn from_duck(value: duckdb_timestamp) -> Result<Self, DuckDBConversionError> {
        // TIMESTAMP_TZ shares the same wire format as TIMESTAMP (UTC microseconds since epoch).
        let micros = value.micros;
        let secs = micros.div_euclid(1_000_000);
        let sub_nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;
        DateTime::<Utc>::from_timestamp(secs, sub_nanos).map(TimestampTz).ok_or_else(|| {
            DuckDBConversionError::ConversionError(format!("timestamp_tz {micros}µs out of range"))
        })
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let micros = self.0.timestamp_micros();
        let raw = duckdb_timestamp { micros };
        // SAFETY: `raw` is a fully initialized `duckdb_timestamp` value.
        Ok(unsafe { duckdb_create_timestamp_tz(raw) })
    }
}

impl TimestampTz {
    /// Convert a raw UTC microseconds-since-epoch value (as stored in a chunk vector) to
    /// `TimestampTz`.
    ///
    /// # Errors
    ///
    /// Returns `DuckDBConversionError` if the timestamp is out of the representable range.
    pub fn from_raw_micros_tz(micros: i64) -> Result<Self, DuckDBConversionError> {
        Self::from_duck(duckdb_timestamp { micros })
    }
}

// Timezone-aware time

/// A microsecond-precision time-with-timezone value, mapping to DuckDB's `TIME WITH TIME ZONE`
/// (`TIME_TZ`).
///
/// DuckDB encodes `TIME_TZ` as a packed 64-bit integer (40 bits of microseconds-since-midnight,
/// 24 bits of UTC offset in seconds).  This struct preserves both components.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimeTz {
    /// The time-of-day component (microsecond precision).
    pub time: NaiveTime,
    /// The UTC offset in seconds (e.g. `3600` = UTC+1, `-18000` = UTC-5).
    pub offset_secs: i32,
}

impl DuckDialect<duckdb_time_tz> for TimeTz {
    fn from_duck(value: duckdb_time_tz) -> Result<Self, DuckDBConversionError> {
        // `duckdb_from_time_tz` decomposes the packed 64-bit encoding into h/m/s/micros + offset.
        // SAFETY: `value` is a valid `duckdb_time_tz` (packed bits from chunk or created above).
        let parts = unsafe { duckdb_from_time_tz(value) };
        let ts = &parts.time;
        let naive = NaiveTime::from_hms_micro_opt(
            ts.hour as u32,
            ts.min as u32,
            ts.sec as u32,
            ts.micros as u32,
        )
        .ok_or_else(|| {
            DuckDBConversionError::ConversionError("Invalid time_tz components".to_string())
        })?;
        Ok(TimeTz { time: naive, offset_secs: parts.offset })
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let micros = (self.time.num_seconds_from_midnight() as i64) * 1_000_000
            + (self.time.nanosecond() as i64) / 1_000;
        // `duckdb_create_time_tz` packs micros + offset into a `duckdb_time_tz`.
        // SAFETY: any i64 micros and i32 offset are valid inputs.
        let raw_tz = unsafe { crate::ffi::duckdb_create_time_tz(micros, self.offset_secs) };
        // SAFETY: `raw_tz` is a valid `duckdb_time_tz` created above.
        Ok(unsafe { duckdb_create_time_tz_value(raw_tz) })
    }
}

// Nanosecond-precision time

/// A [`NaiveTime`] with **nanosecond** precision, mapping to DuckDB's `TIME_NS` type.
///
/// `chrono::NaiveTime` stores sub-second time as nanoseconds internally, so no precision
/// is lost in the round-trip.
pub struct TimeNs(pub NaiveTime);

impl DuckDialect<duckdb_time_ns> for TimeNs {
    fn from_duck(value: duckdb_time_ns) -> Result<Self, DuckDBConversionError> {
        if !(0..86_400_000_000_000).contains(&value.nanos) {
            return Err(DuckDBConversionError::ConversionError("Invalid time_ns".to_string()));
        }
        let secs = (value.nanos / 1_000_000_000) as u32;
        let sub_nanos = (value.nanos % 1_000_000_000) as u32;
        NaiveTime::from_num_seconds_from_midnight_opt(secs, sub_nanos)
            .map(TimeNs)
            .ok_or_else(|| DuckDBConversionError::ConversionError("Invalid time_ns".to_string()))
    }
    fn to_duck(&self) -> Result<duckdb_value, DuckDBConversionError> {
        let nanos = (self.0.num_seconds_from_midnight() as i64) * 1_000_000_000
            + self.0.nanosecond() as i64;
        let raw = duckdb_time_ns { nanos };
        // SAFETY: `raw` is a fully initialized `duckdb_time_ns` value.
        Ok(unsafe { duckdb_create_time_ns(raw) })
    }
}

impl TimeNs {
    /// Convert a raw nanoseconds-since-midnight value (as stored in a chunk vector) to `TimeNs`.
    ///
    /// # Errors
    ///
    /// Returns `DuckDBConversionError` if the nanoseconds value is out of range for a valid time.
    pub fn from_raw_ns(nanos: i64) -> Result<Self, DuckDBConversionError> {
        Self::from_duck(duckdb_time_ns { nanos })
    }
}

impl AppendAble for NaiveDate {
    fn appender_append(
        &mut self,
        appender: crate::ffi::duckdb_appender,
    ) -> crate::error::Result<()> {
        let raw = duckdb_date { days: self.num_days_from_ce() - 719_163 };
        // SAFETY: `raw` is a valid duckdb_date; `appender` is a valid duckdb_appender.
        let rc = unsafe { crate::ffi::duckdb_append_date(appender, raw) };
        // SAFETY: `appender` is valid and non-null.
        unsafe { crate::helpers::duck_result::check_append(rc, appender) }
    }
    fn stmt_append(
        &mut self,
        idx: u64,
        stmt: crate::ffi::duckdb_prepared_statement,
    ) -> crate::error::Result<()> {
        let raw = duckdb_date { days: self.num_days_from_ce() - 719_163 };
        // SAFETY: `raw` is a valid duckdb_date; `stmt`/`idx` are valid.
        let rc = unsafe { crate::ffi::duckdb_bind_date(stmt, idx, raw) };
        crate::helpers::duck_result::check_state(rc)
    }
}

impl AppendAble for NaiveTime {
    fn appender_append(
        &mut self,
        appender: crate::ffi::duckdb_appender,
    ) -> crate::error::Result<()> {
        let micros = (self.num_seconds_from_midnight() as i64) * 1_000_000
            + (self.nanosecond() as i64) / 1_000;
        let raw = duckdb_time { micros };
        // SAFETY: `raw` is a valid duckdb_time; `appender` is valid.
        let rc = unsafe { crate::ffi::duckdb_append_time(appender, raw) };
        // SAFETY: `appender` is valid and non-null.
        unsafe { crate::helpers::duck_result::check_append(rc, appender) }
    }
    fn stmt_append(
        &mut self,
        idx: u64,
        stmt: crate::ffi::duckdb_prepared_statement,
    ) -> crate::error::Result<()> {
        let micros = (self.num_seconds_from_midnight() as i64) * 1_000_000
            + (self.nanosecond() as i64) / 1_000;
        let raw = duckdb_time { micros };
        // SAFETY: `raw` is a valid duckdb_time; `stmt`/`idx` are valid.
        let rc = unsafe { crate::ffi::duckdb_bind_time(stmt, idx, raw) };
        crate::helpers::duck_result::check_state(rc)
    }
}

impl AppendAble for NaiveDateTime {
    fn appender_append(
        &mut self,
        appender: crate::ffi::duckdb_appender,
    ) -> crate::error::Result<()> {
        let micros = self.and_utc().timestamp() * 1_000_000
            + self.and_utc().timestamp_subsec_micros() as i64;
        let raw = duckdb_timestamp { micros };
        // SAFETY: `raw` is a valid duckdb_timestamp; `appender` is valid.
        let rc = unsafe { crate::ffi::duckdb_append_timestamp(appender, raw) };
        // SAFETY: `appender` is valid and non-null.
        unsafe { crate::helpers::duck_result::check_append(rc, appender) }
    }
    fn stmt_append(
        &mut self,
        idx: u64,
        stmt: crate::ffi::duckdb_prepared_statement,
    ) -> crate::error::Result<()> {
        let micros = self.and_utc().timestamp() * 1_000_000
            + self.and_utc().timestamp_subsec_micros() as i64;
        let raw = duckdb_timestamp { micros };
        // SAFETY: `raw` is a valid duckdb_timestamp; `stmt`/`idx` are valid.
        let rc = unsafe { crate::ffi::duckdb_bind_timestamp(stmt, idx, raw) };
        crate::helpers::duck_result::check_state(rc)
    }
}

impl AppendAble for Duration {
    fn appender_append(
        &mut self,
        appender: crate::ffi::duckdb_appender,
    ) -> crate::error::Result<()> {
        let micros = self.num_microseconds().unwrap_or(0);
        let raw = duckdb_interval { months: 0, days: 0, micros };
        // SAFETY: `raw` is a valid duckdb_interval; `appender` is valid.
        let rc = unsafe { crate::ffi::duckdb_append_interval(appender, raw) };
        // SAFETY: `appender` is valid and non-null.
        unsafe { crate::helpers::duck_result::check_append(rc, appender) }
    }
    fn stmt_append(
        &mut self,
        idx: u64,
        stmt: crate::ffi::duckdb_prepared_statement,
    ) -> crate::error::Result<()> {
        let micros = self.num_microseconds().unwrap_or(0);
        let raw = duckdb_interval { months: 0, days: 0, micros };
        // SAFETY: `raw` is a valid duckdb_interval; `stmt`/`idx` are valid.
        let rc = unsafe { crate::ffi::duckdb_bind_interval(stmt, idx, raw) };
        crate::helpers::duck_result::check_state(rc)
    }
}

// For `TimestampS`, `TimestampMs`, `TimestampNs`, `TimeTz`, `TimeNs`:
// no dedicated `duckdb_append_*` / `duckdb_bind_*` function exists, so we go through
// the `duckdb_value` path via `DuckDialect::to_duck()`.
impl_appendable_via_to_duck_native!(TimestampS);
impl_appendable_via_to_duck_native!(TimestampMs);
impl_appendable_via_to_duck_native!(TimestampNs);
impl_appendable_via_to_duck_native!(TimeTz);
impl_appendable_via_to_duck_native!(TimeNs);

/// `TimestampTz` uses the dedicated `duckdb_bind_timestamp_tz` for `stmt_append`
/// (no dedicated appender function exists — fall back to the value path).
impl AppendAble for TimestampTz {
    fn stmt_append(
        &mut self,
        idx: u64,
        stmt: crate::ffi::duckdb_prepared_statement,
    ) -> crate::error::Result<()> {
        let raw = duckdb_timestamp { micros: self.0.timestamp_micros() };
        // SAFETY: `raw` is a valid `duckdb_timestamp` (UTC microseconds since epoch).
        // `stmt` is a valid prepared statement; `idx` is a 1-based parameter index.
        let rc = unsafe { crate::ffi::duckdb_bind_timestamp_tz(stmt, idx, raw) };
        crate::helpers::duck_result::check_state(rc)
    }

    fn appender_append(
        &mut self,
        appender: crate::ffi::duckdb_appender,
    ) -> crate::error::Result<()> {
        use crate::error::Error;
        use crate::types::DuckDialect as _;
        let dv = self.to_duck().map_err(Error::ConversionError)?;
        // SAFETY: `appender` is valid; `dv` is an owned value appended and destroyed here.
        unsafe { crate::types::appendable::append_owned_value(appender, dv) }
    }
}

// DuckLogicalType + From<T> for DuckValue

macro_rules! impl_duck_logical_type {
    ($rust_type:ty, $duck_type:expr) => {
        impl DuckLogicalType for $rust_type {
            fn duck_logical_type() -> Result<duckdb_logical_type, DuckDBConversionError> {
                // SAFETY: `$duck_type` is always a valid duckdb_type constant.
                Ok(unsafe { duckdb_create_logical_type($duck_type) })
            }
        }
    };
}

impl_duck_logical_type!(NaiveDate, DUCKDB_TYPE_DUCKDB_TYPE_DATE);
impl_duck_logical_type!(NaiveTime, DUCKDB_TYPE_DUCKDB_TYPE_TIME);
impl_duck_logical_type!(NaiveDateTime, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP);
impl_duck_logical_type!(DateTime<Utc>, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ);
impl_duck_logical_type!(Duration, DUCKDB_TYPE_DUCKDB_TYPE_INTERVAL);
impl_duck_logical_type!(TimeTz, DUCKDB_TYPE_DUCKDB_TYPE_TIME_TZ);
impl_duck_logical_type!(TimestampS, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_S);
impl_duck_logical_type!(TimestampMs, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_MS);
impl_duck_logical_type!(TimestampNs, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_NS);
impl_duck_logical_type!(TimestampTz, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ);
impl_duck_logical_type!(TimeNs, DUCKDB_TYPE_DUCKDB_TYPE_TIME_NS);

impl From<NaiveDate> for value::DuckValue {
    fn from(v: NaiveDate) -> Self {
        value::DuckValue::Date(v)
    }
}
impl From<NaiveTime> for value::DuckValue {
    fn from(v: NaiveTime) -> Self {
        value::DuckValue::Time(v)
    }
}
impl From<NaiveDateTime> for value::DuckValue {
    fn from(v: NaiveDateTime) -> Self {
        value::DuckValue::Timestamp(v)
    }
}
impl From<DateTime<Utc>> for value::DuckValue {
    fn from(v: DateTime<Utc>) -> Self {
        value::DuckValue::TimestampTz(v)
    }
}
impl From<Duration> for value::DuckValue {
    fn from(v: Duration) -> Self {
        value::DuckValue::Interval(v)
    }
}
impl From<TimeTz> for value::DuckValue {
    fn from(v: TimeTz) -> Self {
        value::DuckValue::TimeTz(v)
    }
}
impl From<TimestampS> for value::DuckValue {
    fn from(v: TimestampS) -> Self {
        value::DuckValue::TimestampS(v.0)
    }
}
impl From<TimestampMs> for value::DuckValue {
    fn from(v: TimestampMs) -> Self {
        value::DuckValue::TimestampMs(v.0)
    }
}
impl From<TimestampNs> for value::DuckValue {
    fn from(v: TimestampNs) -> Self {
        value::DuckValue::TimestampNs(v.0)
    }
}
impl From<TimestampTz> for value::DuckValue {
    fn from(v: TimestampTz) -> Self {
        value::DuckValue::TimestampTz(v.0)
    }
}
impl From<TimeNs> for value::DuckValue {
    fn from(v: TimeNs) -> Self {
        value::DuckValue::TimeNs(v.0)
    }
}

// Tests

#[cfg(test)]
#[allow(clippy::undocumented_unsafe_blocks)]
mod test_chrono_conversion {
    use super::*;

    #[test]
    fn test_duration_conversion() {
        use super::*;
        let duration = Duration::new(3661, 0).unwrap();
        let mut duck_value = duration.to_duck().unwrap();
        // from_duck now takes duckdb_interval directly; extract it via the getter.
        let raw = unsafe { duckdb_get_interval(duck_value) };
        let converted_duration = Duration::from_duck(raw).unwrap();
        assert_eq!(duration, converted_duration);
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_date_conversion() {
        use super::*;
        let date = NaiveDate::from_ymd_opt(2023, 10, 1).unwrap();
        let mut duck_value = date.to_duck().unwrap();
        // from_duck now takes duckdb_date directly.
        let raw = unsafe { duckdb_get_date(duck_value) };
        let converted_date = NaiveDate::from_duck(raw).unwrap();
        assert_eq!(date, converted_date);
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_time_conversion() {
        use super::*;
        let time = NaiveTime::from_hms_opt(12, 30, 45).unwrap();
        let mut duck_value = time.to_duck().unwrap();
        // from_duck now takes duckdb_time directly.
        let raw = unsafe { duckdb_get_time(duck_value) };
        let converted_time = NaiveTime::from_duck(raw).unwrap();
        assert_eq!(time, converted_time);
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_datetime_conversion() {
        use super::*;
        let datetime = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2023, 10, 1).unwrap(),
            NaiveTime::from_hms_opt(12, 30, 45).unwrap(),
        );
        let mut duck_value = datetime.to_duck().unwrap();
        // from_duck now takes duckdb_timestamp directly.
        let raw = unsafe { duckdb_get_timestamp(duck_value) };
        let converted_datetime = NaiveDateTime::from_duck(raw).unwrap();
        assert_eq!(datetime, converted_datetime);
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_timestamp_s_conversion() {
        use super::*;
        let dt = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2024, 1, 1).unwrap(),
            NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
        );
        let wrapper = TimestampS(dt);
        let mut duck_value = wrapper.to_duck().unwrap();
        // from_duck now takes duckdb_timestamp_s directly.
        let raw = unsafe { duckdb_get_timestamp_s(duck_value) };
        let converted = TimestampS::from_duck(raw).unwrap();
        // Seconds precision: sub-second part is truncated.
        assert_eq!(converted.0.date(), dt.date());
        assert_eq!(converted.0.second(), dt.second());
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_timestamp_s_from_raw() {
        use super::*;
        let secs: i64 = 1_704_067_200; // 2024-01-01 00:00:00 UTC
        let converted = TimestampS::from_raw_secs(secs).unwrap();
        assert_eq!(converted.0.and_utc().timestamp(), secs);
    }

    #[test]
    fn test_timestamp_ms_conversion() {
        use super::*;
        let dt = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2024, 6, 15).unwrap(),
            NaiveTime::from_hms_milli_opt(12, 30, 45, 500).unwrap(),
        );
        let wrapper = TimestampMs(dt);
        let mut duck_value = wrapper.to_duck().unwrap();
        // from_duck now takes duckdb_timestamp_ms directly.
        let raw = unsafe { duckdb_get_timestamp_ms(duck_value) };
        let converted = TimestampMs::from_duck(raw).unwrap();
        assert_eq!(converted.0.date(), dt.date());
        assert_eq!(converted.0.second(), dt.second());
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_timestamp_ms_from_raw() {
        use super::*;
        let millis: i64 = 1_718_451_045_500; // 2024-06-15 12:30:45.500
        let converted = TimestampMs::from_raw_millis(millis).unwrap();
        assert_eq!(converted.0.and_utc().timestamp_millis(), millis);
    }

    #[test]
    fn test_timestamp_ns_conversion_preserves_nanos() {
        use super::*;
        let dt = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2024, 12, 31).unwrap(),
            // 123_456_789 ns = 123_456 µs + 789 ns — nanoseconds must survive the round-trip.
            NaiveTime::from_hms_nano_opt(23, 59, 59, 123_456_789).unwrap(),
        );
        let wrapper = TimestampNs(dt);
        let mut duck_value = wrapper.to_duck().unwrap();
        // from_duck now takes duckdb_timestamp_ns directly.
        let raw = unsafe { duckdb_get_timestamp_ns(duck_value) };
        let converted = TimestampNs::from_duck(raw).unwrap();
        // Full nanosecond round-trip.
        assert_eq!(converted.0, dt);
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_timestamp_ns_from_raw_preserves_nanos() {
        use super::*;
        // epoch + 123_456_789 ns = 1970-01-01 00:00:00.123456789 UTC
        let nanos: i64 = 123_456_789;
        let converted = TimestampNs::from_raw_nanos(nanos).unwrap();
        assert_eq!(converted.0.and_utc().timestamp_nanos_opt().unwrap(), nanos);
    }

    #[test]
    fn test_timestamp_tz_conversion() {
        use super::*;
        let dt = DateTime::<Utc>::from_timestamp(1_718_451_045, 500_000_000).unwrap();
        let wrapper = TimestampTz(dt);
        let mut duck_value = wrapper.to_duck().unwrap();
        // from_duck now takes duckdb_timestamp directly (TZ and plain share wire format).
        let raw = unsafe { duckdb_get_timestamp_tz(duck_value) };
        let converted = TimestampTz::from_duck(raw).unwrap();
        // Microsecond round-trip (500ms → 500_000µs is preserved).
        assert_eq!(converted.0.timestamp_micros(), dt.timestamp_micros());
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_timestamp_tz_from_raw() {
        use super::*;
        let micros: i64 = 1_718_451_045_000_000;
        let converted = TimestampTz::from_raw_micros_tz(micros).unwrap();
        assert_eq!(converted.0.timestamp_micros(), micros);
    }

    #[test]
    fn test_time_tz_conversion() {
        use super::*;
        let tz = TimeTz {
            time: NaiveTime::from_hms_micro_opt(14, 30, 0, 123_456).unwrap(),
            offset_secs: 3_600, // UTC+1
        };
        let mut duck_value = tz.to_duck().unwrap();
        // from_duck now takes duckdb_time_tz directly.
        let raw = unsafe { duckdb_get_time_tz(duck_value) };
        let converted = TimeTz::from_duck(raw).unwrap();
        assert_eq!(converted.time, tz.time);
        assert_eq!(converted.offset_secs, tz.offset_secs);
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_time_ns_conversion() {
        use super::*;
        // 14:30:00.123456789 — 789 sub-microsecond nanoseconds must survive.
        let t = NaiveTime::from_hms_nano_opt(14, 30, 0, 123_456_789).unwrap();
        let wrapper = TimeNs(t);
        let mut duck_value = wrapper.to_duck().unwrap();
        // from_duck now takes duckdb_time_ns directly.
        let raw = unsafe { duckdb_get_time_ns(duck_value) };
        let converted = TimeNs::from_duck(raw).unwrap();
        assert_eq!(converted.0, t);
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn test_time_ns_from_raw() {
        use super::*;
        let nanos: i64 = 14 * 3_600_000_000_000 + 30 * 60_000_000_000 + 123_456_789;
        let converted = TimeNs::from_raw_ns(nanos).unwrap();
        let expected = NaiveTime::from_hms_nano_opt(14, 30, 0, 123_456_789).unwrap();
        assert_eq!(converted.0, expected);
    }

    #[test]
    fn negative_fractional_timestamps_use_euclidean_seconds() {
        use super::*;
        let expected = NaiveDate::from_ymd_opt(1969, 12, 31)
            .unwrap()
            .and_hms_nano_opt(23, 59, 59, 999_999_000)
            .unwrap();
        assert_eq!(NaiveDateTime::from_duck(duckdb_timestamp { micros: -1 }).unwrap(), expected);
        assert_eq!(TimestampTz::from_raw_micros_tz(-1).unwrap().0.naive_utc(), expected);
        let expected_ns = NaiveDate::from_ymd_opt(1969, 12, 31)
            .unwrap()
            .and_hms_nano_opt(23, 59, 59, 999_999_999)
            .unwrap();
        assert_eq!(TimestampNs::from_raw_nanos(-1).unwrap().0, expected_ns);
    }

    #[test]
    fn invalid_raw_values_are_rejected() {
        use super::*;
        assert!(TimeNs::from_raw_ns(-1).is_err());
        assert!(TimeNs::from_raw_ns(86_400_000_000_000).is_err());
        assert!(TimestampS::from_raw_secs(i64::MAX).is_err());
        assert!(TimestampMs::from_raw_millis(i64::MAX).is_err());
        assert!(TimestampTz::from_raw_micros_tz(i64::MAX).is_err());
    }

    #[test]
    fn interval_components_use_duckdb_month_length() {
        use super::*;
        let raw = duckdb_interval { months: -2, days: 3, micros: 4_000_005 };
        let expected = Duration::days(-57) + Duration::microseconds(4_000_005);
        assert_eq!(Duration::from_duck(raw).unwrap(), expected);
    }

    #[test]
    fn time_conversion_truncates_to_microseconds() {
        use super::*;
        let time = NaiveTime::from_hms_nano_opt(12, 30, 45, 123_456_789).unwrap();
        let mut duck_value = time.to_duck().unwrap();
        let raw = unsafe { duckdb_get_time(duck_value) };
        let converted = NaiveTime::from_duck(raw).unwrap();
        assert_eq!(converted, NaiveTime::from_hms_micro_opt(12, 30, 45, 123_456).unwrap());
        unsafe { duckdb_destroy_value(&mut duck_value) };
    }

    #[test]
    fn temporal_types_bind_through_real_prepared_statements() {
        use crate::{connection::Connection, types::value::DuckValue};

        let mut conn = Connection::open_in_memory().unwrap();
        let date = NaiveDate::from_ymd_opt(2024, 2, 29).unwrap();
        let time = NaiveTime::from_hms_micro_opt(12, 30, 45, 123_456).unwrap();
        let timestamp = date.and_time(time);
        let interval = Duration::seconds(90) + Duration::microseconds(7);
        let mut timestamp_s = TimestampS(timestamp);
        let mut timestamp_ms = TimestampMs(timestamp);
        let mut timestamp_ns = TimestampNs(timestamp);
        let mut time_tz = TimeTz {
            time: NaiveTime::from_hms_micro_opt(12, 30, 45, 123_456).unwrap(),
            offset_secs: 19_800,
        };
        let mut time_ns = TimeNs(NaiveTime::from_hms_nano_opt(12, 30, 45, 123_456_789).unwrap());
        let mut timestamp_tz = TimestampTz(
            DateTime::parse_from_rfc3339("2024-02-29T12:30:45.123456Z")
                .unwrap()
                .with_timezone(&Utc),
        );
        let mut date = date;
        let mut time = time;
        let mut timestamp = timestamp;
        let mut interval = interval;

        let mut rows = conn
            .execute_with(
                "SELECT $1::DATE AS d, $2::TIME AS t, $3::TIMESTAMP AS ts, $4::INTERVAL AS i, \
             $5::TIMESTAMP_S AS tss, $6::TIMESTAMP_MS AS tsm, $7::TIMESTAMP_NS AS tsn, \
             $8::TIMETZ AS ttz, $9::TIME_NS AS tn, $10::TIMESTAMPTZ AS tstz",
                &mut [
                    &mut date,
                    &mut time,
                    &mut timestamp,
                    &mut interval,
                    &mut timestamp_s,
                    &mut timestamp_ms,
                    &mut timestamp_ns,
                    &mut time_tz,
                    &mut time_ns,
                    &mut timestamp_tz,
                ],
            )
            .unwrap();
        let row = rows.next().unwrap().unwrap();
        assert_eq!(row.get("d"), Some(&DuckValue::Date(date)));
        assert_eq!(row.get("t"), Some(&DuckValue::Time(time)));
        assert_eq!(row.get("ts"), Some(&DuckValue::Timestamp(timestamp)));
        assert_eq!(row.get("i"), Some(&DuckValue::Interval(interval)));
        assert_eq!(
            row.get("tss"),
            Some(&DuckValue::TimestampS(timestamp_s.0.with_nanosecond(0).unwrap()))
        );
        assert_eq!(
            row.get("tsm"),
            Some(&DuckValue::TimestampMs(timestamp_ms.0.with_nanosecond(123_000_000).unwrap()))
        );
        assert_eq!(row.get("tsn"), Some(&DuckValue::TimestampNs(timestamp_ns.0)));
        assert!(matches!(row.get("ttz"), Some(DuckValue::TimeTz(_))));
        assert_eq!(row.get("tn"), Some(&DuckValue::TimeNs(time_ns.0)));
        assert_eq!(row.get("tstz"), Some(&DuckValue::TimestampTz(timestamp_tz.0)));
    }

    #[test]
    fn temporal_types_append_through_real_appender() {
        use crate::{connection::Connection, types::value::DuckValue, AppendAble};

        struct TemporalRow {
            date: NaiveDate,
            time: NaiveTime,
            timestamp: NaiveDateTime,
            interval: Duration,
            timestamp_s: TimestampS,
            timestamp_ms: TimestampMs,
            timestamp_ns: TimestampNs,
            time_tz: TimeTz,
            time_ns: TimeNs,
            timestamp_tz: TimestampTz,
        }

        impl AppendAble for TemporalRow {
            fn appender_append(
                &mut self,
                appender: crate::ffi::duckdb_appender,
            ) -> crate::error::Result<()> {
                self.date.appender_append(appender)?;
                self.time.appender_append(appender)?;
                self.timestamp.appender_append(appender)?;
                self.interval.appender_append(appender)?;
                self.timestamp_s.appender_append(appender)?;
                self.timestamp_ms.appender_append(appender)?;
                self.timestamp_ns.appender_append(appender)?;
                self.time_tz.appender_append(appender)?;
                self.time_ns.appender_append(appender)?;
                self.timestamp_tz.appender_append(appender)
            }

            fn stmt_append(
                &mut self,
                _idx: u64,
                _stmt: crate::ffi::duckdb_prepared_statement,
            ) -> crate::error::Result<()> {
                unreachable!("TemporalRow is only used by an appender")
            }
        }

        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE temporal_values (d DATE, t TIME, ts TIMESTAMP, i INTERVAL, \
             tss TIMESTAMP_S, tsm TIMESTAMP_MS, tsn TIMESTAMP_NS, ttz TIMETZ, \
             tn TIME_NS, tstz TIMESTAMPTZ)",
        )
        .unwrap();
        let date = NaiveDate::from_ymd_opt(2024, 2, 29).unwrap();
        let time = NaiveTime::from_hms_micro_opt(12, 30, 45, 123_456).unwrap();
        let timestamp = date.and_time(time);
        let expected_tz = DateTime::parse_from_rfc3339("2024-02-29T12:30:45.123456Z")
            .unwrap()
            .with_timezone(&Utc);
        let mut row = TemporalRow {
            date,
            time,
            timestamp,
            interval: Duration::seconds(90) + Duration::microseconds(7),
            timestamp_s: TimestampS(timestamp),
            timestamp_ms: TimestampMs(timestamp),
            timestamp_ns: TimestampNs(timestamp),
            time_tz: TimeTz { time, offset_secs: 19_800 },
            time_ns: TimeNs(NaiveTime::from_hms_nano_opt(12, 30, 45, 123_456_789).unwrap()),
            timestamp_tz: TimestampTz(expected_tz),
        };
        {
            let mut appender = conn.appender("temporal_values", "main").unwrap();
            appender.append(&mut row).unwrap();
            appender.save().unwrap();
        }

        let result = conn
            .execute("SELECT d, t, ts, i, tss, tsm, tsn, ttz, tn, tstz FROM temporal_values")
            .unwrap();
        let stored = result.into_iter().next().unwrap().unwrap();
        assert_eq!(stored.get("d"), Some(&DuckValue::Date(date)));
        assert_eq!(stored.get("t"), Some(&DuckValue::Time(time)));
        assert_eq!(stored.get("ts"), Some(&DuckValue::Timestamp(timestamp)));
        assert_eq!(stored.get("i"), Some(&DuckValue::Interval(row.interval)));
        assert_eq!(
            stored.get("tss"),
            Some(&DuckValue::TimestampS(timestamp.with_nanosecond(0).unwrap()))
        );
        assert_eq!(
            stored.get("tsm"),
            Some(&DuckValue::TimestampMs(timestamp.with_nanosecond(123_000_000).unwrap()))
        );
        assert_eq!(stored.get("tsn"), Some(&DuckValue::TimestampNs(timestamp)));
        assert!(matches!(stored.get("ttz"), Some(DuckValue::TimeTz(_))));
        assert_eq!(stored.get("tn"), Some(&DuckValue::TimeNs(row.time_ns.0)));
        assert_eq!(stored.get("tstz"), Some(&DuckValue::TimestampTz(expected_tz)));
    }

    #[test]
    fn temporal_from_conversions_and_logical_types() {
        use crate::types::value::DuckValue;
        let nd = NaiveDate::from_ymd_opt(2021, 6, 15).unwrap();
        let nt = NaiveTime::from_hms_opt(1, 2, 3).unwrap();
        let ndt = nd.and_time(nt);
        let dt = DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc);
        let dur = Duration::seconds(5);
        let ttz = TimeTz { time: nt, offset_secs: 3600 };

        // `From<T> for DuckValue` for the chrono types and the precision wrappers.
        assert_eq!(DuckValue::from(nd), DuckValue::Date(nd));
        assert_eq!(DuckValue::from(nt), DuckValue::Time(nt));
        assert_eq!(DuckValue::from(ndt), DuckValue::Timestamp(ndt));
        assert_eq!(DuckValue::from(dt), DuckValue::TimestampTz(dt));
        assert_eq!(DuckValue::from(dur), DuckValue::Interval(dur));
        assert_eq!(DuckValue::from(ttz), DuckValue::TimeTz(ttz));
        assert_eq!(DuckValue::from(TimestampS(ndt)), DuckValue::TimestampS(ndt));
        assert_eq!(DuckValue::from(TimestampMs(ndt)), DuckValue::TimestampMs(ndt));
        assert_eq!(DuckValue::from(TimestampNs(ndt)), DuckValue::TimestampNs(ndt));
        assert_eq!(DuckValue::from(TimestampTz(dt)), DuckValue::TimestampTz(dt));
        assert_eq!(DuckValue::from(TimeNs(nt)), DuckValue::TimeNs(nt));

        // `DuckLogicalType::duck_logical_type()` for every temporal type (raw handles ignored).
        let _ = <NaiveDate as DuckLogicalType>::duck_logical_type();
        let _ = <NaiveTime as DuckLogicalType>::duck_logical_type();
        let _ = <NaiveDateTime as DuckLogicalType>::duck_logical_type();
        let _ = <DateTime<Utc> as DuckLogicalType>::duck_logical_type();
        let _ = <Duration as DuckLogicalType>::duck_logical_type();
        let _ = <TimeTz as DuckLogicalType>::duck_logical_type();
        let _ = <TimestampS as DuckLogicalType>::duck_logical_type();
        let _ = <TimestampMs as DuckLogicalType>::duck_logical_type();
        let _ = <TimestampNs as DuckLogicalType>::duck_logical_type();
        let _ = <TimestampTz as DuckLogicalType>::duck_logical_type();
        let _ = <TimeNs as DuckLogicalType>::duck_logical_type();
    }
}
