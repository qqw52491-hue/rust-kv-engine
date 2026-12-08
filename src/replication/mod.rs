pub mod election;
pub(crate) mod journal;
pub(crate) mod master;
mod replay;
pub(crate) mod slave;

pub(crate) enum Replication {
    Primary(master::Primary),
    Replica(slave::Replica),
}
