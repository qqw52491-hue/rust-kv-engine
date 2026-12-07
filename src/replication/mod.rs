pub mod election;
pub(crate) mod master;
pub(crate) mod slave;

pub(crate) enum Replication {
    Primary(master::Primary),
    Replica(slave::Replica),
}
