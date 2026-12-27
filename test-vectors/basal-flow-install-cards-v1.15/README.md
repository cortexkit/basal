# The recipient on an automation approval card

These are the [five v1.14 cases](../basal-flow-install-cards-v1.14/README.md).
When the manifest sends a digest to `$audience` and that means one named
Fonso, `Notifies` now names the same Fonso as `Works for`. This changes
`works-for-agent.json` and `moved.json`. Workspace and global audiences
still allow a different recipient each time. The manifest and approval
options do not change.

To compare the recorded requests with the ones Automations files:

```sh
cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_say_for_whom_a_flow_works_and_name_its_recipients -- --exact
```
