//! The daemon-attested prefrontal module and principal.

pub const CORE_MODULE: &str = "prefrontal";
pub const CORE_PRINCIPAL: &str = "reserved:prefrontal";

pub fn is_core_module(id: &str) -> bool {
    id == CORE_MODULE
}
