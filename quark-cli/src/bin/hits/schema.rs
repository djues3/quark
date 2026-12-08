//! ClickBench's 105 columns, in headerless CSV order. Integers are widened to
//! Int64; dates/timestamps remain ISO-formatted strings. The CSV decoder treats
//! empty fields as null, so string fields (including UserAgentMinor and HitColor)
//! are nullable here. These queries do not distinguish empty strings from nulls.
use quark_client::prelude::*;

/// Columns used by the supported queries, in their original relative order.
/// Matches the headerless hits-pruned.csv export.
pub fn pruned_schema() -> Schema {
    pruned_schema_with_date_type(DataType::Utf8)
}

/// Pruned ClickBench schema for official `hits.parquet` where `EventDate` is
/// stored as integer days since 1970-01-01 (`UInt16`, widened to `Int64`).
#[allow(dead_code)]
pub fn parquet_pruned_schema() -> Schema {
    pruned_schema_with_date_type(DataType::Int64)
}

fn pruned_schema_with_date_type(event_date_type: DataType) -> Schema {
    Schema::new([
        Field::new("EventDate", event_date_type, false),
        Field::new("UserID", DataType::Int64, false),
        Field::new("URL", DataType::Utf8, true),
        Field::new("ResolutionWidth", DataType::Int64, false),
        Field::new("AdvEngineID", DataType::Int64, false),
    ])
    .expect("Pruned ClickBench field names are unique")
}

pub fn schema() -> Schema {
    full_schema(DataType::Utf8)
}

/// Full 105-column schema matching official ClickBench `hits.parquet`, where
/// `EventDate` is `UInt16` (days since 1970-01-01) and `EventTime`,
/// `ClientEventTime`, and `LocalEventTime` are `Int64` Unix epoch seconds.
#[allow(dead_code)]
pub fn parquet_schema() -> Schema {
    full_schema(DataType::Int64)
}

fn full_schema(temporal_type: DataType) -> Schema {
    use DataType::{Int64, Utf8};
    Schema::new([
        Field::new("WatchID", Int64, false),
        Field::new("JavaEnable", Int64, false),
        Field::new("Title", Utf8, true),
        Field::new("GoodEvent", Int64, false),
        Field::new("EventTime", temporal_type.clone(), false),
        Field::new("EventDate", temporal_type.clone(), false),
        Field::new("CounterID", Int64, false),
        Field::new("ClientIP", Int64, false),
        Field::new("RegionID", Int64, false),
        Field::new("UserID", Int64, false),
        Field::new("CounterClass", Int64, false),
        Field::new("OS", Int64, false),
        Field::new("UserAgent", Int64, false),
        Field::new("URL", Utf8, true),
        Field::new("Referer", Utf8, true),
        Field::new("IsRefresh", Int64, false),
        Field::new("RefererCategoryID", Int64, false),
        Field::new("RefererRegionID", Int64, false),
        Field::new("URLCategoryID", Int64, false),
        Field::new("URLRegionID", Int64, false),
        Field::new("ResolutionWidth", Int64, false),
        Field::new("ResolutionHeight", Int64, false),
        Field::new("ResolutionDepth", Int64, false),
        Field::new("FlashMajor", Int64, false),
        Field::new("FlashMinor", Int64, false),
        Field::new("FlashMinor2", Utf8, true),
        Field::new("NetMajor", Int64, false),
        Field::new("NetMinor", Int64, false),
        Field::new("UserAgentMajor", Int64, false),
        Field::new("UserAgentMinor", Utf8, true),
        Field::new("CookieEnable", Int64, false),
        Field::new("JavascriptEnable", Int64, false),
        Field::new("IsMobile", Int64, false),
        Field::new("MobilePhone", Int64, false),
        Field::new("MobilePhoneModel", Utf8, true),
        Field::new("Params", Utf8, true),
        Field::new("IPNetworkID", Int64, false),
        Field::new("TraficSourceID", Int64, false),
        Field::new("SearchEngineID", Int64, false),
        Field::new("SearchPhrase", Utf8, true),
        Field::new("AdvEngineID", Int64, false),
        Field::new("IsArtifical", Int64, false),
        Field::new("WindowClientWidth", Int64, false),
        Field::new("WindowClientHeight", Int64, false),
        Field::new("ClientTimeZone", Int64, false),
        Field::new("ClientEventTime", temporal_type.clone(), false),
        Field::new("SilverlightVersion1", Int64, false),
        Field::new("SilverlightVersion2", Int64, false),
        Field::new("SilverlightVersion3", Int64, false),
        Field::new("SilverlightVersion4", Int64, false),
        Field::new("PageCharset", Utf8, true),
        Field::new("CodeVersion", Int64, false),
        Field::new("IsLink", Int64, false),
        Field::new("IsDownload", Int64, false),
        Field::new("IsNotBounce", Int64, false),
        Field::new("FUniqID", Int64, false),
        Field::new("OriginalURL", Utf8, true),
        Field::new("HID", Int64, false),
        Field::new("IsOldCounter", Int64, false),
        Field::new("IsEvent", Int64, false),
        Field::new("IsParameter", Int64, false),
        Field::new("DontCountHits", Int64, false),
        Field::new("WithHash", Int64, false),
        Field::new("HitColor", Utf8, true),
        Field::new("LocalEventTime", temporal_type, false),
        Field::new("Age", Int64, false),
        Field::new("Sex", Int64, false),
        Field::new("Income", Int64, false),
        Field::new("Interests", Int64, false),
        Field::new("Robotness", Int64, false),
        Field::new("RemoteIP", Int64, false),
        Field::new("WindowName", Int64, false),
        Field::new("OpenerName", Int64, false),
        Field::new("HistoryLength", Int64, false),
        Field::new("BrowserLanguage", Utf8, true),
        Field::new("BrowserCountry", Utf8, true),
        Field::new("SocialNetwork", Utf8, true),
        Field::new("SocialAction", Utf8, true),
        Field::new("HTTPError", Int64, false),
        Field::new("SendTiming", Int64, false),
        Field::new("DNSTiming", Int64, false),
        Field::new("ConnectTiming", Int64, false),
        Field::new("ResponseStartTiming", Int64, false),
        Field::new("ResponseEndTiming", Int64, false),
        Field::new("FetchTiming", Int64, false),
        Field::new("SocialSourceNetworkID", Int64, false),
        Field::new("SocialSourcePage", Utf8, true),
        Field::new("ParamPrice", Int64, false),
        Field::new("ParamOrderID", Utf8, true),
        Field::new("ParamCurrency", Utf8, true),
        Field::new("ParamCurrencyID", Int64, false),
        Field::new("OpenstatServiceName", Utf8, true),
        Field::new("OpenstatCampaignID", Utf8, true),
        Field::new("OpenstatAdID", Utf8, true),
        Field::new("OpenstatSourceID", Utf8, true),
        Field::new("UTMSource", Utf8, true),
        Field::new("UTMMedium", Utf8, true),
        Field::new("UTMCampaign", Utf8, true),
        Field::new("UTMContent", Utf8, true),
        Field::new("UTMTerm", Utf8, true),
        Field::new("FromTag", Utf8, true),
        Field::new("HasGCLID", Int64, false),
        Field::new("RefererHash", Int64, false),
        Field::new("URLHash", Int64, false),
        Field::new("CLID", Int64, false),
    ])
    .expect("ClickBench field names are unique")
}
