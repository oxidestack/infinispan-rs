# Where the port differs from Java

| Java (Infinispan 14.0.35.Final) | Here | Why |
|---|---|---|
| `commands/write/RemoveCommand.shouldReplicate`: a removal that finds nothing on the primary owner is not sent to the backups, a retried one (and a retried `computeIfPresent`) neither | a retried one is sent (`cache::write_pipeline`, `apply_on_primary`) | the new primary owner of a retried removal may have applied the first attempt as a backup, and another owner may not: not sent, that owner keeps the removed entry. The frames are the ones any removal uses |
