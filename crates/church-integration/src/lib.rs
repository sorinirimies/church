//! Nothing here: the tests in `tests/` use the church crates together, the way a program would, so that what each crate promises is checked where
//! they meet (a saga over actors on other nodes, behind resilience policies; sealed actors through a real MQTT broker; a sealed channel over real
//! UDP sockets; transactional state changed by many actors at once).
