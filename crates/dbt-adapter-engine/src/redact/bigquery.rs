//! BigQuery errors reach dbt through one of two drivers, which wrap the text that
//! BigQuery sent in different ways:
//!
//! ```text
//! [bq] Could not complete job: invalidQuery: <text> (query) (Query: <job link>)
//! [BigQuery] googleapi: Error 400: <text>, invalidQuery (Query: <job link>)
//! [BigQuery] job execution failed: {Location: "query"; Message: "<text>"; Reason: "invalid"}
//! ```
//!
//! The first is from the default driver, <https://github.com/dbt-labs/bigquery-adbc>.
//! The others are from <https://github.com/dbt-labs/arrow-adbc>, which
//! `DBT_ADBC_BIGQUERY_USE_FOUNDRY=0` selects.

use std::sync::LazyLock;

use adbc_core::error::{Error, Status};
use regex::Regex;

const REDACTED: &str = "[details redacted: they may contain row values]";

/// BigQuery reasons and gRPC codes that never describe the evaluation of a query over
/// rows or the parsing of a loaded file. A code that isn't here is assumed to.
const SAFE_CODES: &[&str] = &[
    // https://cloud.google.com/bigquery/docs/error-messages
    "accessDenied",
    "backendError",
    "badGateway",
    "billingNotEnabled",
    "billingTierLimitExceeded",
    "blocked",
    "duplicate",
    "internalError",
    "jobBackendError",
    "jobInternalError",
    "jobRateLimitExceeded",
    "notFound",
    "policyViolation",
    "quotaExceeded",
    "rateLimitExceeded",
    "resourceInUse",
    "resourcesExceeded",
    "responseTooLarge",
    "stopped",
    "tableUnavailable",
    "timeout",
    // https://pkg.go.dev/google.golang.org/grpc/codes
    "Aborted",
    "AlreadyExists",
    "Canceled",
    "DeadlineExceeded",
    "Internal",
    "NotFound",
    "PermissionDenied",
    "ResourceExhausted",
    "Unauthenticated",
    "Unavailable",
    "Unimplemented",
];

/// Reasons and gRPC codes that can come with a row value.
const UNSAFE_REASONS: &[&str] = &["InvalidArgument", "badRequest", "invalid", "invalidQuery"];

/// Starts of messages about the query text, the schema or the shape of the data.
///
/// BigQuery uses the reason `invalidQuery` both for these and for errors that quote
/// the row that failed (`Bad int64 value: <value>`), so only the text tells them apart.
/// The value-quoting messages can't be enumerated: GoogleSQL has over a hundred, and
/// `ERROR()`, `RAISE` and JavaScript UDFs emit free text. So this lists the safe ones.
///
/// Some of these quote the query text, which is logged anyway. The exception is SQL
/// that `EXECUTE IMMEDIATE` builds from row values, which these can still quote.
///
/// Before adding an entry, check that no message in the runtime code starts with it:
/// <https://github.com/google/googlesql/tree/0a80a3b976a6e2e3f892ed615e63ee9c72ea8a3e/googlesql/public/functions>
const SAFE_MESSAGE_PREFIXES: &[&str] = &[
    // Query text
    "Cannot access field ",
    "Cannot query over table ",
    "Column list",
    "Duplicate column ",
    "Function not found: ",
    "HAVING clause expression references column ",
    "Inserted row has wrong column count",
    "Invalid cast from ",
    "Invalid dataset ID ",
    "Invalid project ID ",
    "No matching signature for ",
    "ORDER BY clause expression references column ",
    "Query column ",
    "SELECT list expression references column ",
    "Star expansion",
    "Syntax error: ",
    "Table-valued function not found",
    "Unrecognized name: ",
    "Value has type ",
    // Schema and access
    "Access Denied: ",
    "Already Exists: ",
    "Cannot add fields ",
    "Cannot replace a table with a different partitioning spec",
    "Not found: ",
    "Provided Schema does not match Table ",
    // Shape of the data
    "Resources exceeded during query execution",
    "Scalar subquery produced more than one element",
    "UPDATE/MERGE must match at most one source row for each target row",
];

/// The fixed part of common messages that quote row values, kept so that a redacted
/// error still says what went wrong.
const VALUE_MESSAGE_LABELS: &[&str] = &[
    "Array index",
    "Bad bool value",
    "Bad double value",
    "Bad float value",
    "Bad int64 value",
    "BIGNUMERIC overflow",
    "Could not cast literal",
    "Could not parse",
    "Date value out of range",
    "Division by zero",
    "Error while reading data",
    "Failed to parse input string",
    "Invalid BIGNUMERIC value",
    "Invalid NUMERIC value",
    "Invalid date",
    "Invalid datetime",
    "Invalid time zone",
    "Invalid timestamp",
    "division by zero",
    "int64 overflow",
    "numeric overflow",
];

/// Starts of messages that the driver or the network stack wrote, not BigQuery.
const DRIVER_MESSAGE_PREFIXES: &[&str] = &[
    "CSV ingest ",
    "Failed to execute '",
    "Get \"",
    "Post \"",
    "Put \"",
    "Query job did not complete",
    "Storage API is not available for query",
    "Unknown statement option ",
    "cannot execute ",
    "context canceled",
    "context deadline exceeded",
    "create Dataproc ",
    "create batch: ",
    "failed to ",
    "fetch token: ",
    "job creation timed out ",
    "no job but query is ",
    "oauth2: ",
    "open \"",
    "operation did not complete within ",
    "parse batch YAML: ",
    "parse credential JSON: ",
    "read credential file: ",
    "submit Dataproc job: ",
    "the colab notebook execution job ",
    "unknown ",
];

/// Starts of errors from Python model jobs. What follows can be the output of the
/// user's code, such as a traceback.
const PYTHON_JOB_PREFIXES: &[&str] = &[
    "batch failed or timed out",
    "dataproc job error",
    "dataproc job failed or timed out",
    "operation failed",
];

pub(super) fn redact_row_values(mut err: Error) -> Error {
    match err.status {
        // The driver sets these itself, and never for a failed evaluation.
        Status::Cancelled
        | Status::NotFound
        | Status::NotImplemented
        | Status::Timeout
        | Status::Unauthenticated
        | Status::Unauthorized => {}
        // Most errors, failed evaluations included, arrive as `Unknown`.
        _ => {
            if let Some(message) = redact_message(&err.message) {
                err.message = message;
            }
        }
    }
    err
}

/// Text that BigQuery sent, and the wrapper that the driver put around it.
struct ServerError<'a> {
    /// Everything before `text`.
    context: &'a str,
    /// A BigQuery reason, HTTP status or gRPC code.
    code: &'a str,
    text: &'a str,
}

impl<'a> ServerError<'a> {
    /// Finds the first wrapper in `message`. Only the first one counts, because the
    /// text inside it can contain anything.
    fn find(message: &'a str) -> Option<Self> {
        static WRAPPER: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(concat!(
                r"(?:(?:^|[:\]] )googleapi: Error (?<http>\d{3}): ",
                r#"|\{Location: "[^"]*"; Message: ""#,
                r"|(?:^|[:\]] )rpc error: code = (?<grpc>[A-Za-z]+) desc = ",
                r"|^\[bq\] Could not [^:]*: (?<bq>[A-Za-z]+|[45]\d\d [A-Za-z ]+): )",
                r"(?:Query error: )?",
            ))
            .expect("valid regex")
        });
        let wrapper = WRAPPER.captures(message)?;
        // Any other word may be the start of free text, which `context` must not keep.
        if let Some(reason) = wrapper.name("bq").map(|reason| reason.as_str())
            && reason.chars().all(char::is_alphabetic)
            && !SAFE_CODES.contains(&reason)
            && !UNSAFE_REASONS.contains(&reason)
        {
            return None;
        }
        let (context, text) = message.split_at(wrapper.get(0)?.end());
        let code = ["http", "grpc", "bq"]
            .iter()
            .find_map(|name| wrapper.name(name))
            .map_or_else(|| struct_reason(text), |code| code.as_str());
        Some(Self {
            context,
            code,
            text,
        })
    }

    fn is_safe(&self) -> bool {
        // Messages that start with common words, matched in full so that the text of an
        // `ERROR()` call is not mistaken for one.
        static SAFE_MESSAGE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(concat!(
                r"^(?:Column name \S+ is ambiguous",
                r"|Name \S+ (?:not found inside \S+|is ambiguous between .*)",
                r"|Field name \S+ does not exist in .*",
                r"|Required field \S+ cannot be null",
                r#")(?: at \[\d+:\d+\])?(?:, \w+| \(\w*\)|"; Reason: "\w*"\})?$"#,
            ))
            .expect("valid regex")
        });

        // BigQuery reports a failed evaluation as a 400 and nothing else.
        let http_status = self.code.split(' ').next().unwrap_or_default();
        let is_safe_code = match http_status.parse::<u16>() {
            Ok(status) => status != 400,
            Err(_) => SAFE_CODES.contains(&self.code),
        };
        // More errors can follow the first one.
        // https://github.com/googleapis/google-api-go-client/blob/main/googleapi/googleapi.go
        let is_single = !self.text.contains("\nMore details:");
        is_safe_code
            || (is_single
                && (find_prefix(self.text, SAFE_MESSAGE_PREFIXES).is_some()
                    || SAFE_MESSAGE.is_match(self.text)))
    }
}

/// The reason in `<text>"; Reason: "<reason>"}`.
fn struct_reason(text: &str) -> &str {
    text.rsplit_once("\"; Reason: \"")
        .and_then(|(_, reason)| reason.strip_suffix("\"}"))
        .unwrap_or_default()
}

/// The redacted form of `message`, or `None` if it is safe as it is.
fn redact_message(message: &str) -> Option<String> {
    static JOB_LINK: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r" \(Query: https://console\.cloud\.google\.com/bigquery\?[^\s()]*\)$")
            .expect("valid regex")
    });

    let (error, job_link) = match JOB_LINK.find(message) {
        Some(link) => message.split_at(link.start()),
        None => (message, ""),
    };
    let untagged = ["[BigQuery] ", "[bq] "]
        .iter()
        .find_map(|tag| error.strip_prefix(tag))
        .unwrap_or(error);
    // `Could not <action>: <error>`
    let untagged = untagged
        .strip_prefix("Could not ")
        .and_then(|rest| rest.split_once(": "))
        .map_or(untagged, |(_, error)| error);

    if let Some(prefix) = find_prefix(untagged, PYTHON_JOB_PREFIXES) {
        return Some(format!("[BigQuery] {prefix}: {REDACTED}"));
    }
    if let Some(server_error) = ServerError::find(error) {
        if server_error.is_safe() {
            return None;
        }
        let ServerError { context, text, .. } = server_error;
        let label = find_prefix(text, VALUE_MESSAGE_LABELS)
            .map(|label| format!("{label}: "))
            .unwrap_or_default();
        let position = position(text);
        return Some(format!("{context}{label}{REDACTED}{position}{job_link}"));
    }
    // `<reason>: <text>`, which the driver uses for the reasons that dbt retries
    let is_safe_reason = untagged
        .split_once(": ")
        .is_some_and(|(reason, _)| SAFE_CODES.contains(&reason));
    if is_safe_reason || find_prefix(untagged, DRIVER_MESSAGE_PREFIXES).is_some() {
        return None;
    }
    Some(format!("[BigQuery] {REDACTED}{job_link}"))
}

/// The ` at [<line>:<column>]` that ends some messages, before what the driver appends.
fn position(text: &str) -> &str {
    static POSITION: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"( at \[\d{1,6}:\d{1,6}\])(?:, \w+| \(\w*\)|"; Reason: "\w*"\})?$"#)
            .expect("valid regex")
    });
    POSITION
        .captures(text)
        .and_then(|captures| captures.get(1))
        .map_or("", |position| position.as_str())
}

fn find_prefix(text: &str, prefixes: &[&'static str]) -> Option<&'static str> {
    prefixes.iter().copied().find(|p| text.starts_with(p))
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINK: &str = " (Query: https://console.cloud.google.com/bigquery?project=p&j=bq:US:j-1&page=queryresults)";

    fn redact(message: &str) -> String {
        redact_row_values(Error::with_message_and_status(message, Status::Unknown)).message
    }

    #[test]
    fn row_values_are_removed() {
        let texts = [
            "Bad int64 value: SECRET",
            "Bad double value: SECRET: x (SECRET)",
            "Query error: Invalid date: 'SECRET' at [3:5]",
            "Failed to parse input string \"SECRET\"",
            "Division by zero: SECRET / 0",
            "Array index SECRET is out of bounds",
            "Error while reading data, error message: Could not parse 'SECRET' as INT64",
            // `ERROR()`, `RAISE` and JavaScript UDFs
            "SECRET",
            "Error: SECRET at UDF$1(STRING) line 1, columns 6-7",
            // Text that looks like a safe error
            "SECRET: x",
            "SECRET rpc error: code = NotFound desc = x",
            "Name SECRET is invalid",
            "Required field SECRET is bad",
            "SECRET googleapi: Error 404: Not found: SECRET",
            "SECRET; Syntax error: SECRET, notFound",
            "a\"; Reason: \"notFound\"} SECRET",
            "bad row\nSECRET\n[Bridge] SECRET (Query: SECRET)",
            "Syntax error: x\nMore details:\nReason: invalidQuery, Message: SECRET\n",
        ];
        for text in texts {
            for message in [
                format!("[BigQuery] googleapi: Error 400: {text}, invalidQuery{LINK}"),
                format!(
                    "[BigQuery] failed to start query job: googleapi: Error 400: {text}, invalid"
                ),
                format!(
                    "[BigQuery] job execution failed: {{Location: \"query\"; Message: \"{text}\"; Reason: \"invalid\"}}"
                ),
                format!("[BigQuery] rpc error: code = InvalidArgument desc = {text}"),
                format!("[BigQuery] dataproc job error: {text}"),
                format!("[bq] dataproc job error: googleapi: Error 404: {text}"),
                format!("[bq] Could not CSV load job: invalid: {text} (query)"),
                format!("[bq] Could not complete job: invalidQuery: {text} (query){LINK}"),
                format!("[bq] Could not complete job: someNewReason: {text} ()"),
                format!("[bq] Could not run query: 400 Bad Request: {text}"),
                format!("[bq] Could not run query: {text}"),
                text.to_string(),
            ] {
                let redacted = redact(&message);
                assert!(!redacted.contains("SECRET"), "{message} -> {redacted}");
                assert!(redacted.contains(REDACTED), "{message} -> {redacted}");
            }
        }
    }

    #[test]
    fn redacted_message_keeps_what_helps_to_debug() {
        // The inputs are what the drivers return for these errors.
        let cases = [
            (
                format!("[BigQuery] googleapi: Error 400: Bad int64 value: SECRET at [1:8], invalidQuery{LINK}"),
                format!("[BigQuery] googleapi: Error 400: Bad int64 value: {REDACTED} at [1:8]{LINK}"),
            ),
            (
                "[BigQuery] job execution failed: {Location: \"query\"; Message: \"Error while reading data, error message: Could not parse 'SECRET' as INT64\"; Reason: \"invalid\"}".to_string(),
                format!("[BigQuery] job execution failed: {{Location: \"query\"; Message: \"Error while reading data: {REDACTED}"),
            ),
            (
                format!("[bq] Could not complete job: invalidQuery: Bad int64 value: SECRET at [12:3] (query){LINK}"),
                format!("[bq] Could not complete job: invalidQuery: Bad int64 value: {REDACTED} at [12:3]{LINK}"),
            ),
        ];
        for (message, expected) in cases {
            assert_eq!(redact(&message), expected);
        }
    }

    #[test]
    fn messages_without_row_values_are_unchanged() {
        for error in [
            "[BigQuery] googleapi: Error 400: Syntax error: Unexpected \"x\" at [1:8], invalidQuery",
            "[BigQuery] googleapi: Error 400: Query error: Unrecognized name: foo at [1:8], invalidQuery",
            "[BigQuery] googleapi: Error 400: Name x not found inside t at [1:8], invalidQuery",
            "[bq] Could not complete job: invalidQuery: Column name id is ambiguous at [1:8] (query)",
            "[bq] Could not complete job: invalidQuery: Required field id cannot be null (query)",
            "[bq] Could not complete job: policyViolation: VPC Service Controls: denied ()",
            "[BigQuery] googleapi: Error 400: UPDATE/MERGE must match at most one source row for each target row, invalidQuery",
            "[BigQuery] googleapi: Error 400: Resources exceeded during query execution: x, resourcesExceeded",
            "[BigQuery] googleapi: Error 403: Access Denied: Table p:d.t: no, accessDenied",
            "[BigQuery] googleapi: Error 404: Not found: Dataset p:d was not found in location US, notFound",
            "internalError: An internal error",
            "[BigQuery] Post \"https://bigquery.googleapis.com/\": dial tcp: i/o timeout",
            "[BigQuery] Unknown statement option 'x'",
            "[BigQuery] Storage API is not available for query: https://console.cloud.google.com/x",
            "[BigQuery] rpc error: code = PermissionDenied desc = no",
            "[bq] Could not complete job: notFound: Not found: Dataset p:d ()",
            "[bq] Could not run query: 503 Service Unavailable: try again",
            "[bq] create batch: rpc error: code = PermissionDenied desc = no",
            "[bq] Could not run query: failed to Post https://bigquery.googleapis.com/: EOF",
        ] {
            let message = format!("{error}{LINK}");
            assert_eq!(redact(&message), message);
        }
    }

    #[test]
    fn safe_prefixes_and_labels_do_not_overlap() {
        for prefix in SAFE_MESSAGE_PREFIXES {
            for label in VALUE_MESSAGE_LABELS {
                assert!(!label.starts_with(prefix) && !prefix.starts_with(label));
            }
        }
    }
}
