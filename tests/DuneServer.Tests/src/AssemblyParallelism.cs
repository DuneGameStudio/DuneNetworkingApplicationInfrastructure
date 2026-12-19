using Xunit;

// Several classes here bind real loopback listeners and pick their port by binding a
// probe socket, reading the number and releasing it. Released numbers go straight back
// to the OS pool, so classes running side by side can be handed the same port — one
// test's client then reaches another test's listener, and a listener bind can fail.
// Socket tests in this assembly run sequentially; the suite is seconds either way.
[assembly: CollectionBehavior(DisableTestParallelization = true)]
