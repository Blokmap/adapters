use otel::{build_attr, build_target};

pub const AUDIT_TARGET: &str = build_target!("audit");

pub const ACTOR_TYPE: &str = build_attr!("actor", "type");
pub const ACTOR_NAME: &str = build_attr!("actor", "name");
