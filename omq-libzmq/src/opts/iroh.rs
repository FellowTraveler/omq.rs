//! Experimental draft options, snapshotted independently for each endpoint.

use super::raw::{OptIn, OptOut};
use omq_tokio::{IrohOptions, IrohRelayMode};
pub(crate) mod context;

use std::ffi::c_int;

pub(crate) const ZMQ_IROH_SECRETKEY: c_int = 1100;
pub(crate) const ZMQ_IROH_PUBLICKEY: c_int = 1101;
pub(crate) const ZMQ_IROH_DISCOVERY: c_int = 1102;
pub(crate) const ZMQ_IROH_RELAY_MODE: c_int = 1103;
pub(crate) const ZMQ_IROH_RELAY_URL: c_int = 1104;
pub(crate) const ZMQ_IROH_CONNECT_ADDR: c_int = 1105;
pub(crate) const ZMQ_IROH_CONNECT_RELAY: c_int = 1106;
pub(crate) const ZMQ_IROH_RANDOM_ROUTING_ID: c_int = 1107;
pub(crate) const ZMQ_IROH_HANDOVER: c_int = 1108;
pub(crate) const ZMQ_IROH_TRACING: c_int = 1109;

pub(super) fn set(
    sock: &crate::socket::OmqSocket,
    option: c_int,
    value: OptIn,
) -> Result<bool, c_int> {
    if !(ZMQ_IROH_SECRETKEY..=ZMQ_IROH_TRACING).contains(&option) {
        return Ok(false);
    }
    set_value(&mut super::overlay(sock)?.iroh, option, value)?;
    Ok(true)
}

pub(super) fn get(
    sock: &crate::socket::OmqSocket,
    option: c_int,
    out: OptOut,
) -> Result<bool, c_int> {
    if !(ZMQ_IROH_SECRETKEY..=ZMQ_IROH_TRACING).contains(&option) {
        return Ok(false);
    }
    get_value(&super::overlay(sock)?.iroh, option, out)?;
    Ok(true)
}

fn integer(value: OptIn) -> Result<i32, c_int> {
    if value.len != std::mem::size_of::<i32>() {
        return Err(libc::EINVAL);
    }
    value.i32()
}

fn boolean(value: OptIn) -> Result<bool, c_int> {
    match integer(value)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(libc::EINVAL),
    }
}

fn string(value: OptIn) -> Result<String, c_int> {
    let bytes = value.slice().ok_or(libc::EINVAL)?;
    let bytes = bytes.strip_suffix(&[0]).unwrap_or(bytes);
    if bytes.contains(&0) {
        return Err(libc::EINVAL);
    }
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| libc::EINVAL)
}

fn set_value(options: &mut IrohOptions, option: c_int, value: OptIn) -> Result<(), c_int> {
    match option {
        ZMQ_IROH_SECRETKEY => options
            .set_secret_key(value.slice().ok_or(libc::EINVAL)?)
            .map_err(|_| libc::EINVAL)?,
        ZMQ_IROH_DISCOVERY => {
            let flags = integer(value)?;
            if !(0..=7).contains(&flags) {
                return Err(libc::EINVAL);
            }
            options.discovery = u8::try_from(flags).map_err(|_| libc::EINVAL)?;
        }
        ZMQ_IROH_RELAY_MODE => {
            options.relay_mode = match integer(value)? {
                0 => IrohRelayMode::Disabled,
                1 => IrohRelayMode::Default,
                2 => IrohRelayMode::Custom,
                _ => return Err(libc::EINVAL),
            }
        }
        ZMQ_IROH_RELAY_URL => options
            .set_relay_url(&string(value)?)
            .map_err(|_| libc::EINVAL)?,
        ZMQ_IROH_CONNECT_RELAY => options
            .set_connect_relay(&string(value)?)
            .map_err(|_| libc::EINVAL)?,
        ZMQ_IROH_CONNECT_ADDR => {
            let text = string(value)?;
            options.connect_addr = if text.is_empty() {
                None
            } else {
                Some(text.parse().map_err(|_| libc::EINVAL)?)
            };
        }
        ZMQ_IROH_RANDOM_ROUTING_ID => options.random_routing_id = boolean(value)?,
        ZMQ_IROH_HANDOVER => options.handover = boolean(value)?,
        _ => return Err(libc::EINVAL),
    }
    Ok(())
}

fn get_value(options: &IrohOptions, option: c_int, out: OptOut) -> Result<(), c_int> {
    match option {
        ZMQ_IROH_SECRETKEY | ZMQ_IROH_PUBLICKEY => {
            let capacity = out.avail()?;
            if capacity != 32 && capacity < 41 {
                return Err(libc::EINVAL);
            }
            let key = zeroize::Zeroizing::new(if option == ZMQ_IROH_PUBLICKEY {
                options.public_key().map_err(|_| libc::EINVAL)?
            } else {
                options.secret_key().unwrap_or([0; 32])
            });
            out.key(&key)
        }
        ZMQ_IROH_DISCOVERY => out.i32(i32::from(options.discovery)),
        ZMQ_IROH_RELAY_MODE => out.i32(match options.relay_mode {
            IrohRelayMode::Disabled => 0,
            IrohRelayMode::Default => 1,
            IrohRelayMode::Custom => 2,
        }),
        ZMQ_IROH_RELAY_URL => out.string(options.relay_url().as_bytes()),
        ZMQ_IROH_CONNECT_RELAY => out.string(options.connect_relay().as_bytes()),
        ZMQ_IROH_CONNECT_ADDR => out.string(
            options
                .connect_addr
                .map(|addr| addr.to_string())
                .unwrap_or_default()
                .as_bytes(),
        ),
        ZMQ_IROH_RANDOM_ROUTING_ID => out.i32(i32::from(options.random_routing_id)),
        ZMQ_IROH_HANDOVER => out.i32(i32::from(options.handover)),
        _ => Err(libc::EINVAL),
    }
}

#[cfg(test)]
mod tests;
