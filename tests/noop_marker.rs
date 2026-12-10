use crossplane_forge::controller_gen::ResourceShape;
use crossplane_forge::crd::generate_resource_crd;
use crossplane_forge::{ControllerConfig, render_controller, render_resource_types};
use iac_forge::testing::noop;
use iac_forge::{IacResource, test_provider};
use serde_json::Value;

const SENT: &str = "cr.Spec.ForProvider.LegacyMode";

fn controller(resource: &IacResource) -> String {
    let mut shape = ResourceShape::default();
    shape.push_for_provider_fields = true;
    let mut config = ControllerConfig::akeyless_default();
    config.resource_shapes.insert("widget".to_string(), shape);
    render_controller(resource, &test_provider("acme"), &config)
}

fn crd_schema(resource: &IacResource) -> Value {
    let yaml = generate_resource_crd(resource, "acme", "acme.crossplane.io", "v1alpha1")
        .expect("crd renders");
    let crd: Value = serde_norway::from_str(&yaml).expect("crd parses");
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]
        .clone()
}

fn at_provider(resource: &IacResource) -> Value {
    let yaml = generate_resource_crd(resource, "acme", "acme.crossplane.io", "v1alpha1")
        .expect("crd renders");
    let crd: Value = serde_norway::from_str(&yaml).expect("crd parses");
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["status"]["properties"]
        ["atProvider"]["properties"]
        .clone()
}

#[test]
fn noop_marker_field_stays_in_crd_optional_and_marked_deprecated() {
    let spec = crd_schema(&noop::carried_resource());
    let for_provider = &spec["forProvider"];
    let field = &for_provider["properties"][noop::NOOP_CANONICAL];
    assert!(field.is_object(), "noop field missing from forProvider: {for_provider}");
    let description = field["description"].as_str().expect("description");
    assert!(
        description.starts_with(&noop::message()),
        "description lacks the deprecation note: {description}"
    );
    assert!(description.contains(noop::NOTE));
    let required: Vec<&str> = for_provider["required"]
        .as_array()
        .map(|r| r.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    assert!(!required.contains(&noop::NOOP_CANONICAL), "noop field required: {required:?}");
    assert!(required.contains(&noop::KEPT_API));
}

#[test]
fn noop_marker_field_is_never_observed() {
    let carried = at_provider(&noop::carried_resource());
    assert!(carried.get(noop::NOOP_CANONICAL).is_none(), "noop field in atProvider: {carried}");
    let old = at_provider(&noop::old_resource());
    assert!(old.get(noop::NOOP_CANONICAL).is_some(), "old field missing from atProvider: {old}");
}

#[test]
fn noop_marker_field_stays_in_go_types_with_deprecation_doc() {
    let go = render_resource_types(&noop::carried_resource(), &test_provider("acme"));
    assert!(go.contains("LegacyMode"), "LegacyMode missing from types:\n{go}");
    assert!(go.contains(&noop::message()), "deprecation doc missing from types:\n{go}");
    let old = render_resource_types(&noop::old_resource(), &test_provider("acme"));
    assert!(!old.contains(&noop::message()));
}

#[test]
fn noop_marker_field_is_never_sent() {
    let carried = controller(&noop::carried_resource());
    assert!(!carried.contains(SENT), "noop field sent in request body:\n{carried}");
    let old = controller(&noop::old_resource());
    assert!(old.contains(SENT), "old field not sent in request body:\n{old}");
}
