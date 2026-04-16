#![feature(box_patterns)]
#![feature(bufreader_peek)]

use std::{
    hash::BuildHasherDefault,
    path::PathBuf,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use rustc_hash::FxHasher;

use self::{
    reader::TraceReader, server::serve, span_graph_ref::SpanGraphRef, span_ref::SpanRef,
    store_container::StoreContainer,
};

mod bottom_up;
mod reader;
mod self_time_tree;
mod server;
mod span;
mod span_bottom_up_ref;
mod span_graph_ref;
mod span_ref;
mod store;
pub mod store_container;
mod string_tuple_ref;
mod timestamp;
mod u64_empty_string;
mod u64_string;
mod viewer;

#[allow(
    dead_code,
    reason = "It's actually used, not sure why it is marked as dead code"
)]
type FxIndexMap<K, V> = indexmap::IndexMap<K, V, BuildHasherDefault<FxHasher>>;

/// Starts the trace server on a background thread and returns the store
/// immediately. The WebSocket server runs non-blocking.
pub fn start_turbopack_trace_server(path: PathBuf, port: Option<u16>) -> Arc<StoreContainer> {
    let store = Arc::new(StoreContainer::new());

    let store_for_reader = store.clone();
    let store_for_server = store.clone();

    TraceReader::spawn(store_for_reader, path);

    thread::spawn(move || {
        serve(store_for_server, port.unwrap_or(5747));
    });

    store
}

const PAGE_SIZE: usize = 20;

/// Options for querying spans from the trace store.
pub struct QueryOptions {
    /// Optional parent span ID (as produced by `SpanInfo::id`).
    /// `None` means root level.
    ///
    /// For aggregated mode, this is a `-`-separated path of segments where
    /// each `a<N>` segment navigates into the aggregated graph child whose
    /// first span index is `N`.  Example: `"a2119-a2120"` means "root graph
    /// child 2119, then its child 2120".
    ///
    /// For raw mode, only the last segment matters (the raw span index).
    pub parent: Option<String>,
    /// When true, aggregate child spans with the same name.
    pub aggregated: bool,
    /// When true, sort results by corrected duration descending.
    pub sort: bool,
    /// Optional substring search query.
    pub search: Option<String>,
    /// 1-based page number.
    pub page: usize,
}

/// Information about a single span (or aggregated group of spans).
pub struct SpanInfo {
    /// Span ID string.
    ///
    /// - A **raw span** is its decimal index: `"123"`.
    /// - An **aggregated span** is `"a"` + the first-span index: `"a123"`.
    ///
    /// To drill into children, concatenate the current parent path with this
    /// ID: e.g. if parent was `"a2119"` and this ID is `"a2120"`, pass
    /// `"a2119-a2120"` as the next `parent`.
    pub id: String,
    /// Display name: `"category title"` or just `"title"`.
    pub name: String,
    /// Raw CPU total time in internal ticks (100 ticks = 1 µs).
    /// For aggregated spans, this is the **first (example) span's** value, not the group total.
    /// See `total_cpu_duration` for the group total.
    pub cpu_duration: u64,
    /// Concurrency-corrected total time in internal ticks.
    /// For aggregated spans, this is the **first (example) span's** value, not the group total.
    /// See `total_corrected_duration` for the group total.
    pub corrected_duration: u64,
    /// Start of span relative to parent start, in internal ticks.
    pub start_relative_to_parent: i64,
    /// End of span relative to parent start, in internal ticks.
    pub end_relative_to_parent: i64,
    /// Key-value attributes from the span.
    pub args: Vec<(String, String)>,
    /// True if this entry represents an aggregated group of spans.
    pub is_aggregated: bool,
    /// Number of spans in the group (only set for aggregated spans).
    pub count: Option<u64>,
    /// Sum of cpu_duration across all spans in the group.
    pub total_cpu_duration: Option<u64>,
    /// Average cpu_duration across all spans in the group.
    pub avg_cpu_duration: Option<u64>,
    /// Sum of corrected_duration across all spans in the group.
    pub total_corrected_duration: Option<u64>,
    /// Average corrected_duration across all spans in the group.
    pub avg_corrected_duration: Option<u64>,
    /// Raw span ID for aggregated groups (the index of the first span).
    pub first_span_id: Option<String>,
}

/// Result of a `query_spans` call.
pub struct QueryResult {
    pub spans: Vec<SpanInfo>,
    pub page: usize,
    pub total_pages: usize,
    pub total_count: usize,
}

/// Paginate a vec of items. Returns `(page_items, clamped_page, total_pages, total_count)`.
fn paginate<T>(items: Vec<T>, page: usize) -> (Vec<T>, usize, usize, usize) {
    let total_count = items.len();
    let total_pages = total_count.div_ceil(PAGE_SIZE).max(1);
    let page = page.clamp(1, total_pages);
    let start = (page - 1) * PAGE_SIZE;
    let page_items = items.into_iter().skip(start).take(PAGE_SIZE).collect();
    (page_items, page, total_pages, total_count)
}

fn format_span_name(cat: &str, title: &str) -> String {
    if cat.is_empty() {
        title.to_string()
    } else {
        format!("{cat} {title}")
    }
}

/// Walk the aggregation graph tree following a `-`-separated path of `a<N>`
/// segments. Returns the graph node at the end of the path, or `None` if
/// any segment doesn't match.
///
/// Each segment `a<N>` selects the child `SpanGraphRef` whose first span
/// index equals `N`.
fn resolve_graph_by_path<'a>(store: &'a store::Store, path: &str) -> Option<SpanGraphRef<'a>> {
    let segments: Vec<&str> = path.split('-').collect();
    if segments.is_empty() {
        return None;
    }

    // Start from the root graph children.
    let root_children: Vec<SpanGraphRef<'a>> = store
        .root_span()
        .graph()
        .filter_map(|event| match event {
            span_graph_ref::SpanGraphEventRef::Child { graph } => Some(graph),
            span_graph_ref::SpanGraphEventRef::SelfTime { .. } => None,
        })
        .collect();

    let mut current_node: Option<SpanGraphRef<'a>> = None;

    for (i, segment) in segments.iter().enumerate() {
        let index_str = segment.strip_prefix('a')?;
        let target_index: usize = index_str.parse().ok()?;

        let children = if i == 0 {
            &root_children
        } else {
            // We need the children of current_node. Since we can't store
            // them across iterations easily, we re-collect each time.
            // This is fine because the path depth is small.
            return resolve_graph_remaining(current_node.as_ref()?, &segments[i..]);
        };

        current_node = children
            .iter()
            .find(|g| g.first_span().index == target_index)
            .cloned();
        if current_node.is_none() {
            return None;
        }
    }

    current_node
}

/// Continue resolving graph segments starting from a known graph node.
fn resolve_graph_remaining<'a>(
    start: &SpanGraphRef<'a>,
    segments: &[&str],
) -> Option<SpanGraphRef<'a>> {
    let mut current = start.clone();
    for segment in segments {
        let index_str = segment.strip_prefix('a')?;
        let target_index: usize = index_str.parse().ok()?;
        let children: Vec<SpanGraphRef<'a>> = current.children().collect();
        current = children
            .into_iter()
            .find(|g| g.first_span().index == target_index)?;
    }
    Some(current)
}

/// Query spans from the store.
///
/// Waits up to 10 seconds for at least some data to be loaded before
/// returning, so callers don't need to poll separately.
pub fn query_spans(store: &Arc<StoreContainer>, options: QueryOptions) -> QueryResult {
    // Wait briefly for initial data if the store is empty.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        {
            let guard = store.read();
            // root span always exists (index 0); real spans start at index 1
            if guard.spans.len() > 1 {
                break;
            }
        }
        if Instant::now() >= deadline {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }

    let store_guard = store.read();
    let store_ref = &*store_guard;

    if options.aggregated {
        query_spans_aggregated(store_ref, &options)
    } else {
        query_spans_raw(store_ref, &options)
    }
}

/// Aggregated mode: group child spans by name using the SpanGraph tree.
fn query_spans_aggregated(store: &store::Store, options: &QueryOptions) -> QueryResult {
    // Resolve the parent to a SpanGraphRef by walking the graph tree,
    // or use root-level graph children if no parent is given.
    let graph_children: Vec<SpanGraphRef<'_>> = if let Some(ref parent_id) = options.parent {
        if let Some(parent_graph) = resolve_graph_by_path(store, parent_id) {
            parent_graph.children().collect()
        } else {
            // Path didn't resolve — return empty result.
            return QueryResult {
                spans: Vec::new(),
                page: 1,
                total_pages: 1,
                total_count: 0,
            };
        }
    } else {
        store
            .root_span()
            .graph()
            .filter_map(|event| match event {
                span_graph_ref::SpanGraphEventRef::Child { graph } => Some(graph),
                span_graph_ref::SpanGraphEventRef::SelfTime { .. } => None,
            })
            .collect()
    };

    // Get parent start time for relative offsets.
    let parent_start = options
        .parent
        .as_ref()
        .and_then(|id| resolve_span_by_id(store, id))
        .map(|s| *s.start())
        .unwrap_or_default();

    // Apply search filter.
    let mut filtered: Vec<_> = if let Some(ref query) = options.search {
        graph_children
            .into_iter()
            .filter(|g| {
                let (cat, title) = g.nice_name();
                cat.contains(query.as_str()) || title.contains(query.as_str())
            })
            .collect()
    } else {
        graph_children
    };

    // Sort if requested.
    if options.sort {
        filtered.sort_by(|a, b| {
            b.corrected_total_time()
                .cmp(&a.corrected_total_time())
                .then_with(|| b.total_time().cmp(&a.total_time()))
        });
    }

    let (page_items, page, total_pages, total_count) = paginate(filtered, options.page);

    let spans = page_items
        .into_iter()
        .map(|graph| {
            let first = graph.first_span();
            let (cat, title) = graph.nice_name();
            let name = format_span_name(cat, title);
            let count = graph.count() as u64;
            let total_cpu = *graph.total_time();
            let total_corrected = *graph.corrected_total_time();
            let avg_cpu = total_cpu.checked_div(count).unwrap_or(0);
            let avg_corrected = total_corrected.checked_div(count).unwrap_or(0);

            let first_index = first.index;
            let graph_id = format!("a{first_index}");

            // start/end of the first/example span relative to parent.
            let span_start = *first.start();
            let span_end = *first.end();
            let rel_start = (span_start as i64) - (parent_start as i64);
            let rel_end = (span_end as i64) - (parent_start as i64);

            SpanInfo {
                id: graph_id,
                name,
                cpu_duration: *first.total_time(),
                corrected_duration: *first.corrected_total_time(),
                start_relative_to_parent: rel_start,
                end_relative_to_parent: rel_end,
                args: first
                    .args()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                is_aggregated: count > 1,
                count: Some(count),
                total_cpu_duration: Some(total_cpu),
                avg_cpu_duration: Some(avg_cpu),
                total_corrected_duration: Some(total_corrected),
                avg_corrected_duration: Some(avg_corrected),
                first_span_id: Some(first_index.to_string()),
            }
        })
        .collect();

    QueryResult {
        spans,
        page,
        total_pages,
        total_count,
    }
}

/// Raw (non-aggregated) mode: list individual child spans.
fn query_spans_raw(store: &store::Store, options: &QueryOptions) -> QueryResult {
    // Resolve the parent span. For raw mode, only the last segment matters.
    let parent_span: Option<SpanRef<'_>> = options
        .parent
        .as_ref()
        .and_then(|id| resolve_span_by_id(store, id));

    let parent_start = parent_span.as_ref().map(|s| *s.start()).unwrap_or_default();

    let raw_children: Vec<SpanRef<'_>> = if let Some(ref parent) = parent_span {
        parent.children().collect()
    } else {
        store.root_spans().collect()
    };

    // Apply search filter using the span's search index.
    let mut filtered: Vec<_> = if let Some(ref query) = options.search {
        if let Some(ref parent) = parent_span {
            parent.search(query).collect()
        } else {
            store.root_span().search(query).collect()
        }
    } else {
        raw_children
    };

    // Sort if requested.
    if options.sort {
        filtered.sort_by(|a, b| {
            b.corrected_total_time()
                .cmp(&a.corrected_total_time())
                .then_with(|| b.total_time().cmp(&a.total_time()))
        });
    }

    let (page_items, page, total_pages, total_count) = paginate(filtered, options.page);

    let spans = page_items
        .into_iter()
        .map(|span| {
            let (cat, title) = span.nice_name();
            let name = format_span_name(cat, title);
            let span_start = *span.start();
            let span_end = *span.end();
            let rel_start = (span_start as i64) - (parent_start as i64);
            let rel_end = (span_end as i64) - (parent_start as i64);

            SpanInfo {
                id: span.index.to_string(),
                name,
                cpu_duration: *span.total_time(),
                corrected_duration: *span.corrected_total_time(),
                start_relative_to_parent: rel_start,
                end_relative_to_parent: rel_end,
                args: span
                    .args()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                is_aggregated: false,
                count: None,
                total_cpu_duration: None,
                avg_cpu_duration: None,
                total_corrected_duration: None,
                avg_corrected_duration: None,
                first_span_id: None,
            }
        })
        .collect();

    QueryResult {
        spans,
        page,
        total_pages,
        total_count,
    }
}

/// Resolve a span by its MCP ID string.
///
/// For raw span IDs (e.g. `"123"`) or the last segment of a path
/// (e.g. `"a2119-a2120"` → span at index 2120), returns the `SpanRef`.
fn resolve_span_by_id<'a>(store: &'a store::Store, id: &str) -> Option<SpanRef<'a>> {
    // For path-style IDs, take the last segment.
    let last = id.split('-').next_back().unwrap_or(id);
    // Strip the optional "a" prefix that marks aggregated spans.
    let index_str = last.strip_prefix('a').unwrap_or(last);
    let index: usize = index_str.parse().ok()?;
    store.spans.get(index).map(|s| SpanRef {
        span: s,
        store,
        index,
    })
}
