use std::{
    ffi::{c_int, c_void},
    sync::{
        Once,
        atomic::{AtomicBool, Ordering},
    },
};

use super::{
    OptIn, OptOut, ZMQ_IROH_CONNECT_RELAY, ZMQ_IROH_DISCOVERY, ZMQ_IROH_HANDOVER,
    ZMQ_IROH_RANDOM_ROUTING_ID, ZMQ_IROH_RELAY_MODE, ZMQ_IROH_RELAY_URL, ZMQ_IROH_TRACING,
};
use crate::context::OmqContext;

static TRACING: Once = Once::new();
static TRACING_ENABLED: AtomicBool = AtomicBool::new(false);

pub(crate) fn is_string(option: c_int) -> bool {
    matches!(option, ZMQ_IROH_RELAY_URL | ZMQ_IROH_CONNECT_RELAY)
}

fn is_integer(option: c_int) -> bool {
    matches!(
        option,
        ZMQ_IROH_DISCOVERY | ZMQ_IROH_HANDOVER | ZMQ_IROH_RANDOM_ROUTING_ID | ZMQ_IROH_RELAY_MODE
    )
}

pub(crate) fn set_int(ctx: &OmqContext, option: c_int, value: c_int) -> Result<bool, c_int> {
    if option == ZMQ_IROH_TRACING {
        match value {
            0 => {}
            1 => enable_tracing(),
            _ => return Err(libc::EINVAL),
        }
        return Ok(true);
    }
    if !is_integer(option) {
        return Ok(false);
    }
    let mut options = ctx.options.iroh.lock().map_err(|_| crate::error::ETERM)?;
    super::set_value(
        &mut options,
        option,
        OptIn::new((&raw const value).cast(), size_of::<c_int>()),
    )?;
    Ok(true)
}

pub(crate) fn get_int(ctx: &OmqContext, option: c_int) -> Result<Option<c_int>, c_int> {
    if option == ZMQ_IROH_TRACING {
        return Ok(Some(c_int::from(TRACING_ENABLED.load(Ordering::Acquire))));
    }
    if !is_integer(option) {
        return Ok(None);
    }
    let options = ctx.options.iroh.lock().map_err(|_| crate::error::ETERM)?;
    let mut value = 0;
    let mut len = size_of::<c_int>();
    super::get_value(
        &options,
        option,
        OptOut::new((&raw mut value).cast(), &raw mut len),
    )?;
    Ok(Some(value))
}

pub(crate) fn set_string(
    ctx: &OmqContext,
    option: c_int,
    value: *const c_void,
    len: usize,
) -> Result<(), c_int> {
    let mut options = ctx.options.iroh.lock().map_err(|_| crate::error::ETERM)?;
    super::set_value(&mut options, option, OptIn::new(value, len))
}

pub(crate) fn get_string(
    ctx: &OmqContext,
    option: c_int,
    value: *mut c_void,
    len: *mut usize,
) -> Result<(), c_int> {
    let options = ctx.options.iroh.lock().map_err(|_| crate::error::ETERM)?;
    super::get_value(&options, option, OptOut::new(value, len))
}

fn enable_tracing() {
    TRACING.call_once(|| {
        let filter = tracing_subscriber::EnvFilter::try_from_env("IROH_C_LOG")
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"));
        // A host application's subscriber takes precedence. Enabling twice,
        // including from a different context, never replaces it or panics.
        let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
        TRACING_ENABLED.store(true, Ordering::Release);
    });
}
