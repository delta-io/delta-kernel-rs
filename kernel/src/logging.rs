//! Structured tracing events delivered to Kernel bindings.

use std::fmt;

use tracing::field::{Field as TracingField, Visit};
use tracing::{Event, Metadata, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;

struct MessageFieldVisitor {
    message: Option<String>,
}

impl Visit for MessageFieldVisitor {
    fn record_debug(&mut self, field: &TracingField, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}"));
        }
    }

    fn record_str(&mut self, field: &TracingField, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        }
    }
}

/// Delivers the message field and source metadata of each matching tracing event.
/// Attach a tracing-subscriber filter to select the reporting level before message formatting.
pub struct LogEventLayer<F>(F);

impl<F: Fn(&Metadata<'_>, &str)> LogEventLayer<F> {
    /// Creates a layer that borrows each message for the duration of the callback.
    pub fn new(report: F) -> Self {
        Self(report)
    }
}

impl<S: Subscriber, F: Fn(&Metadata<'_>, &str) + 'static> Layer<S> for LogEventLayer<F> {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut visitor = MessageFieldVisitor { message: None };
        event.record(&mut visitor);
        if let Some(message) = visitor.message {
            (self.0)(event.metadata(), &message);
        }
    }
}
