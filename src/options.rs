//! `SocketOptions`: the options of every type of socket.
use crate::consts::*;
use crate::internal::SocketCore;
use crate::internal::sys::{self, SOL_SCTP};
use crate::types::internal::{
    AssocParamsWire, AssocStatsWire, InitMsg, PeerAddrInternal, PeerAddressParamsInternal,
    PrimaryAddressWire, RtoInfoWire, SackInfoWire,
};
use crate::{
    AssociationId, AssociationParams, AssociationStats, Event, InitParams, PeerAddress,
    PeerAddressParams, RtoInfo, SackInfo,
};
use os_socketaddr::OsSocketAddr;
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};

/// The options of a socket.
///
/// Every type of socket returns it from `options()`. Associations that a
/// [`Listener`][crate::Listener] accepts inherit the options of the listener.
///
/// Some options belong to one association. For those, the ID 0 means the defaults for new
/// associations. A one-to-one socket ignores the ID.
///
/// # Examples
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// use oxirush_sctp::{Event, InitParams, Socket, SocketToAssociation};
///
/// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// let options = socket.options();
/// options.set_nodelay(true)?;
/// options.set_init_params(InitParams::streams(4, 4))?; // four streams each way
/// options.subscribe_events(
///     &[Event::Association, Event::Shutdown],
/// )?;
/// assert!(options.nodelay()?);
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Copy)]
pub struct SocketOptions<'a> {
    pub(crate) core: &'a SocketCore,
}

impl std::fmt::Debug for SocketOptions<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SocketOptions")
            .field("fd", &self.fd().as_raw_fd())
            .finish()
    }
}

impl SocketOptions<'_> {
    /// Subscribes to events. `recv` then returns their notifications.
    ///
    /// This applies to the current associations of the socket and to later ones. Subscribe before
    /// `listen` or `connect` to miss no event.
    ///
    /// # Errors
    ///
    /// Returns an error that names the event, if the kernel refuses one.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// use oxirush_sctp::{Event, Socket, SocketToAssociation};
    ///
    /// // The accepted associations inherit the subscription
    /// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// let events = [Event::Association, Event::Shutdown];
    /// socket.options().subscribe_events(&events)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn subscribe_events(&self, events: &[Event]) -> std::io::Result<()> {
        self.core.subscribe_events(events, true)
    }

    /// Unsubscribes from events.
    pub fn unsubscribe_events(&self, events: &[Event]) -> std::io::Result<()> {
        self.core.subscribe_events(events, false)
    }

    /// Sets the number of streams, and how many times a connection is tried.
    ///
    /// It applies to associations that start after this call. A value of 0 leaves the current value.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// use oxirush_sctp::{InitParams, Socket, SocketToAssociation};
    ///
    /// // Ask for four streams each way
    /// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// socket.options().set_init_params(InitParams::streams(4, 4))?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_init_params(&self, params: InitParams) -> std::io::Result<()> {
        let init = InitMsg {
            ostreams: params.outbound_streams,
            istreams: params.inbound_streams,
            retries: params.max_attempts,
            timeout: params.max_init_timeout,
        };
        sys::setsockopt(self.fd(), SOL_SCTP, SCTP_INITMSG, &init)
    }

    /// Returns the values that [`set_init_params`][Self::set_init_params] sets.
    pub fn init_params(&self) -> std::io::Result<InitParams> {
        let empty = InitMsg {
            ostreams: 0,
            istreams: 0,
            retries: 0,
            timeout: 0,
        };
        // Safety: `InitMsg` holds integers only, so any bytes are a valid value.
        let init = unsafe { sys::getsockopt(self.fd(), SOL_SCTP, SCTP_INITMSG, empty)? };
        Ok(InitParams {
            outbound_streams: init.ostreams,
            inbound_streams: init.istreams,
            max_attempts: init.retries,
            max_init_timeout: init.timeout,
        })
    }

    /// Sends small messages at once (`SCTP_NODELAY`).
    ///
    /// This is off by default: a small message can then wait 200 ms for the acknowledgement of the one
    /// before it. Accepted and peeled-off sockets inherit the option.
    pub fn set_nodelay(&self, on: bool) -> std::io::Result<()> {
        sys::setsockopt(self.fd(), SOL_SCTP, SCTP_NODELAY, &libc::c_int::from(on))
    }

    /// Returns whether small messages are sent at once.
    pub fn nodelay(&self) -> std::io::Result<bool> {
        // Safety: every value is a valid `c_int`.
        let nodelay: libc::c_int =
            unsafe { sys::getsockopt(self.fd(), SOL_SCTP, SCTP_NODELAY, 0)? };
        Ok(nodelay != 0)
    }

    /// Chooses what happens when the socket is dropped.
    ///
    /// With `None`, the default, Linux shuts the association down, or aborts it if you have not read
    /// everything. With `Some(Duration::ZERO)`, it aborts the association.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for any other duration, because the drop would block the thread.
    pub fn set_linger(&self, linger: Option<std::time::Duration>) -> std::io::Result<()> {
        if linger.is_some_and(|duration| !duration.is_zero()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid linger: expected None or a duration of 0",
            ));
        }
        let value = libc::linger {
            l_onoff: libc::c_int::from(linger.is_some()),
            l_linger: 0,
        };
        sys::setsockopt(self.fd(), libc::SOL_SOCKET, libc::SO_LINGER, &value)
    }

    /// Sets the retransmission timeouts.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: `min` is greater than `max`, where a 0 counts as the current value, or the
    /// endpoint does not have the association.
    pub fn set_rto_info(&self, info: RtoInfo) -> std::io::Result<()> {
        let wire = RtoInfoWire {
            assoc_id: info.assoc_id,
            initial: info.initial,
            max: info.max,
            min: info.min,
        };
        sys::setsockopt(self.fd(), SOL_SCTP, SCTP_RTOINFO, &wire)
    }

    /// Returns the retransmission timeouts.
    pub fn rto_info(&self, assoc_id: AssociationId) -> std::io::Result<RtoInfo> {
        let wire = RtoInfoWire {
            assoc_id,
            ..Default::default()
        };
        // Safety: the structure holds integers only, so any bytes are a valid value.
        let wire = unsafe { sys::getsockopt(self.fd(), SOL_SCTP, SCTP_RTOINFO, wire)? };
        Ok(RtoInfo {
            assoc_id: wire.assoc_id,
            initial: wire.initial,
            max: wire.max,
            min: wire.min,
        })
    }

    /// Lets several sockets bind to the same address while none of them listens (`SO_REUSEADDR`).
    pub fn set_reuseaddr(&self, on: bool) -> std::io::Result<()> {
        let on = libc::c_int::from(on);
        sys::setsockopt(self.fd(), libc::SOL_SOCKET, libc::SO_REUSEADDR, &on)
    }

    /// Returns whether `SO_REUSEADDR` is on.
    pub fn reuseaddr(&self) -> std::io::Result<bool> {
        // Safety: every value is a valid `c_int`.
        let on: libc::c_int =
            unsafe { sys::getsockopt(self.fd(), libc::SOL_SOCKET, libc::SO_REUSEADDR, 0)? };
        Ok(on != 0)
    }

    /// Returns the heartbeat and the retransmission limit of a path to the peer.
    pub fn peer_address_params(
        &self,
        assoc_id: AssociationId,
        address: SocketAddr,
    ) -> std::io::Result<PeerAddressParams> {
        let value = path_params(assoc_id, address);
        // Safety: every byte pattern is valid for the byte buffer.
        let value = unsafe { sys::getsockopt(self.fd(), SOL_SCTP, SCTP_PEER_ADDR_PARAMS, value)? };
        let bytes = value.bytes;
        Ok(PeerAddressParams {
            assoc_id,
            address,
            heartbeat_enabled: u32::from_ne_bytes(bytes[146..150].try_into().unwrap()) & 1 != 0,
            heartbeat_interval: std::time::Duration::from_millis(u32::from_ne_bytes(
                bytes[132..136].try_into().unwrap(),
            ) as u64),
            path_max_retrans: u16::from_ne_bytes(bytes[136..138].try_into().unwrap()),
        })
    }

    /// Sets the heartbeat and the retransmission limit of a path to the peer.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: the heartbeat interval is not a whole number of milliseconds, or is longer than
    /// `u32::MAX` milliseconds.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// # use oxirush_sctp::{Socket, SocketToAssociation};
    /// # let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// # socket.bind("127.0.0.1:0".parse().unwrap())?;
    /// # let listener = socket.listen(5)?;
    /// # let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// # let client = client.connect(listener.local_addr()?).await?;
    /// # let id = client.status()?.assoc_id;
    /// use std::time::Duration;
    ///
    /// // Send a heartbeat every second. The default is every 30 seconds
    /// let address = client.peer_addrs()?[0];
    /// let mut path = client.options().peer_address_params(id, address)?;
    /// path.heartbeat_interval = Duration::from_secs(1);
    /// client.options().set_peer_address_params(path)?;
    /// let path = client.options().peer_address_params(id, address)?;
    /// assert_eq!(path.heartbeat_interval, Duration::from_secs(1));
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_peer_address_params(&self, params: PeerAddressParams) -> std::io::Result<()> {
        let millis = params.heartbeat_interval.as_millis();
        if !params
            .heartbeat_interval
            .subsec_nanos()
            .is_multiple_of(1_000_000)
            || millis > u32::MAX as u128
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "invalid heartbeat interval: expected whole milliseconds, at most {}, found {:?}",
                    u32::MAX,
                    params.heartbeat_interval
                ),
            ));
        }
        let mut value = path_params(params.assoc_id, params.address);
        value.bytes[132..136].copy_from_slice(&(millis as u32).to_ne_bytes());
        value.bytes[136..138].copy_from_slice(&params.path_max_retrans.to_ne_bytes());
        // SPP_HB_ENABLE or SPP_HB_DISABLE, and SPP_HB_TIME_IS_ZERO for an interval of 0
        let flags: u32 =
            if params.heartbeat_enabled { 1 } else { 2 } | if millis == 0 { 1 << 7 } else { 0 };
        value.bytes[146..150].copy_from_slice(&flags.to_ne_bytes());
        sys::setsockopt(self.fd(), SOL_SCTP, SCTP_PEER_ADDR_PARAMS, &value)
    }

    /// Returns the state of the path to one address of the peer.
    ///
    /// [`ConnectedSocket::paths`][crate::ConnectedSocket::paths] returns every path.
    pub fn peer_address_info(
        &self,
        assoc_id: AssociationId,
        address: SocketAddr,
    ) -> std::io::Result<PeerAddress> {
        let address = OsSocketAddr::from(address);
        let address = address.as_ref();
        // Safety: `PeerAddrInternal` holds integers only, so any bytes are a valid value, and
        // the address fits in its storage.
        let value = unsafe {
            let mut value = std::mem::MaybeUninit::<PeerAddrInternal>::zeroed().assume_init();
            value.assoc_id = assoc_id;
            std::ptr::copy_nonoverlapping(
                address.as_ptr(),
                std::ptr::addr_of_mut!(value.address).cast::<u8>(),
                address.len(),
            );
            sys::getsockopt(self.fd(), SOL_SCTP, SCTP_GET_PEER_ADDR_INFO, value)?
        };
        value.try_into()
    }

    /// Sends a heartbeat to an address of the peer now.
    pub fn request_heartbeat(
        &self,
        assoc_id: AssociationId,
        address: SocketAddr,
    ) -> std::io::Result<()> {
        let mut value = path_params(assoc_id, address);
        // SPP_HB_DEMAND
        value.bytes[146..150].copy_from_slice(&(1_u32 << 2).to_ne_bytes());
        sys::setsockopt(self.fd(), SOL_SCTP, SCTP_PEER_ADDR_PARAMS, &value)
    }

    /// Returns the retransmission limit of an association, its receive windows and the lifetime of its
    /// cookie.
    pub fn association_params(
        &self,
        assoc_id: AssociationId,
    ) -> std::io::Result<AssociationParams> {
        let wire = AssocParamsWire {
            assoc_id,
            ..Default::default()
        };
        // Safety: the structure holds integers only, so any bytes are a valid value.
        let wire = unsafe { sys::getsockopt(self.fd(), SOL_SCTP, SCTP_ASSOCINFO, wire)? };
        Ok(AssociationParams {
            assoc_id: wire.assoc_id,
            max_retransmissions: wire.max_retransmissions,
            peer_addresses: wire.peer_addresses,
            peer_rwnd: wire.peer_rwnd,
            local_rwnd: wire.local_rwnd,
            cookie_life: wire.cookie_life,
        })
    }

    /// Returns the statistics of an association, such as the number of packets and of retransmitted
    /// chunks.
    pub fn association_stats(&self, assoc_id: AssociationId) -> std::io::Result<AssociationStats> {
        let wire = AssocStatsWire {
            assoc_id,
            ..Default::default()
        };
        // Safety: the structure holds integers and opaque octets, so any bytes are a valid
        // value.
        let wire = unsafe { sys::getsockopt(self.fd(), SOL_SCTP, SCTP_GET_ASSOC_STATS, wire)? };
        Ok(AssociationStats {
            assoc_id: wire.assoc_id,
            max_rto: sys::milliseconds(wire.max_rto),
            rtx_chunks: wire.rtx_chunks,
            gap_count: wire.gap_count,
            out_of_sequence_tsns: wire.out_of_sequence_tsns,
            in_dup_chunks: wire.in_dup_chunks,
            out_packets: wire.out_packets,
            in_packets: wire.in_packets,
            out_sacks: wire.out_sacks,
            in_sacks: wire.in_sacks,
        })
    }

    /// Sets the retransmission limit of an association and the lifetime of its cookie.
    ///
    /// A value of 0 leaves the current value. If the peer has several addresses, Linux refuses a limit
    /// above the sum of the limits of the paths ([`PeerAddressParams::path_max_retrans`]).
    pub fn set_association_params(&self, params: AssociationParams) -> std::io::Result<()> {
        // The numbers that Linux only reports are zero: it leaves them as they are
        let wire = AssocParamsWire {
            assoc_id: params.assoc_id,
            max_retransmissions: params.max_retransmissions,
            cookie_life: params.cookie_life,
            ..Default::default()
        };
        sys::setsockopt(self.fd(), SOL_SCTP, SCTP_ASSOCINFO, &wire)
    }

    /// Returns how long an acknowledgement can wait.
    pub fn sack_info(&self, assoc_id: AssociationId) -> std::io::Result<SackInfo> {
        let wire = SackInfoWire {
            assoc_id,
            ..Default::default()
        };
        // Safety: the structure holds integers only, so any bytes are a valid value.
        let wire = unsafe { sys::getsockopt(self.fd(), SOL_SCTP, SCTP_DELAYED_SACK, wire)? };
        Ok(SackInfo {
            assoc_id: wire.assoc_id,
            delay: wire.delay,
            frequency: wire.frequency,
        })
    }

    /// Sets how long an acknowledgement can wait.
    pub fn set_sack_info(&self, info: SackInfo) -> std::io::Result<()> {
        let wire = SackInfoWire {
            assoc_id: info.assoc_id,
            delay: info.delay,
            frequency: info.frequency,
        };
        sys::setsockopt(self.fd(), SOL_SCTP, SCTP_DELAYED_SACK, &wire)
    }

    /// Chooses the address of the peer to send to.
    ///
    /// It must be one of [`peer_addrs`][crate::ConnectedSocket::peer_addrs]. The other addresses are
    /// used if this one fails.
    pub fn set_primary_address(
        &self,
        assoc_id: AssociationId,
        address: SocketAddr,
    ) -> std::io::Result<()> {
        // `struct sctp_prim`: the association, then the address
        let mut wire = PrimaryAddressWire { bytes: [0; 132] };
        wire.bytes[..4].copy_from_slice(&assoc_id.to_ne_bytes());
        let address = OsSocketAddr::from(address);
        let address = address.as_ref();
        wire.bytes[4..4 + address.len()].copy_from_slice(address);
        sys::setsockopt(self.fd(), SOL_SCTP, SCTP_PRIMARY_ADDR, &wire)
    }

    /// Sets the DSCP of the packets, from 0 to 63. For example, 46 is expedited forwarding.
    ///
    /// Set it before `connect` or `listen`, so that the first packets have it.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: the value is above 63.
    pub fn set_dscp(&self, dscp: u8) -> std::io::Result<()> {
        if dscp > 63 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid DSCP: expected 0 to 63, found {dscp}"),
            ));
        }
        // The six high bits of the traffic class of IPv4 and of IPv6. A socket of IPv6 can
        // carry IPv4 as well, and is given both.
        let class = libc::c_int::from(dscp) << 2;
        if sys::socket_domain(self.fd())? == libc::AF_INET6 {
            sys::setsockopt(self.fd(), libc::IPPROTO_IPV6, libc::IPV6_TCLASS, &class)?;
        }
        sys::setsockopt(self.fd(), libc::IPPROTO_IP, libc::IP_TOS, &class)
    }

    /// Returns the DSCP of the packets.
    pub fn dscp(&self) -> std::io::Result<u8> {
        let (level, name) = if sys::socket_domain(self.fd())? == libc::AF_INET6 {
            (libc::IPPROTO_IPV6, libc::IPV6_TCLASS)
        } else {
            (libc::IPPROTO_IP, libc::IP_TOS)
        };
        // Safety: every value is a valid `c_int`.
        let class: libc::c_int = unsafe { sys::getsockopt(self.fd(), level, name, 0)? };
        Ok((class >> 2) as u8 & 0x3f)
    }

    /// Sets the size of the send buffer, in octets (`SO_SNDBUF`).
    ///
    /// A message must fit in this buffer. Linux doubles the value, and limits it to twice
    /// `net.core.wmem_max`. [`send_buffer_size`][Self::send_buffer_size] returns the actual size.
    pub fn set_send_buffer_size(&self, octets: usize) -> std::io::Result<()> {
        self.set_buffer_size(libc::SO_SNDBUF, octets)
    }

    /// Returns the size of the send buffer, in octets.
    pub fn send_buffer_size(&self) -> std::io::Result<usize> {
        self.buffer_size(libc::SO_SNDBUF)
    }

    /// Sets the size of the receive buffer, in octets (`SO_RCVBUF`).
    ///
    /// Make it at least as large as the longest message that you expect. A longer message can take
    /// seconds, or never arrive. Linux doubles the value, and limits it to twice `net.core.rmem_max`.
    pub fn set_recv_buffer_size(&self, octets: usize) -> std::io::Result<()> {
        self.set_buffer_size(libc::SO_RCVBUF, octets)
    }

    /// Returns the size of the receive buffer, in octets.
    pub fn recv_buffer_size(&self) -> std::io::Result<usize> {
        self.buffer_size(libc::SO_RCVBUF)
    }

    /// Sets the maximum size of a received message, in octets. The default is 4 MiB.
    ///
    /// A longer message is discarded, and `recv` returns an `InvalidData` error.
    pub fn set_max_message_size(&self, octets: usize) {
        self.core.set_max_message_size(octets);
    }

    /// Returns the maximum size of a received message, in octets.
    pub fn max_message_size(&self) -> usize {
        self.core.max_message_size()
    }

    fn fd(&self) -> BorrowedFd<'_> {
        self.core.as_fd()
    }

    // The size of a buffer of the socket, in octets. Linux doubles the number that it is
    // given, for its own bookkeeping, and reports the double.
    fn set_buffer_size(&self, name: libc::c_int, octets: usize) -> std::io::Result<()> {
        let octets = libc::c_int::try_from(octets).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "invalid buffer size: expected at most {} octets, found {octets}",
                    libc::c_int::MAX
                ),
            )
        })?;
        sys::setsockopt(self.fd(), libc::SOL_SOCKET, name, &octets)
    }

    fn buffer_size(&self, name: libc::c_int) -> std::io::Result<usize> {
        // Safety: every value is a valid `c_int`.
        let octets: libc::c_int = unsafe { sys::getsockopt(self.fd(), libc::SOL_SOCKET, name, 0)? };
        Ok(octets.max(0) as usize)
    }
}

// `struct sctp_paddrparams` for a path, as bytes: Linux packs it and aligns it to 4.
fn path_params(assoc_id: AssociationId, address: SocketAddr) -> PeerAddressParamsInternal {
    let mut value = PeerAddressParamsInternal { bytes: [0; 156] };
    value.bytes[..4].copy_from_slice(&assoc_id.to_ne_bytes());
    let address = OsSocketAddr::from(address);
    let address = address.as_ref();
    value.bytes[4..4 + address.len()].copy_from_slice(address);
    value
}
