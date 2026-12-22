---
---

A Rust client session whose leader stopped now finishes its shutdown: a drain ends with an error, because the leader never confirmed the last events, instead of waiting without end for the interrupted push, which kept the leader's databases and the event log's lock until the process ended.
