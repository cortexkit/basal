# board wait-root sample

`read.json` is the Basal `board.read` reply for agent `ag_root_waiter`,
copied byte for byte from prefrontal commit `cf4c7f838f`, tag
`board-wait-root-v1`.

Its one lane holds five blocked items: a chain ending at an open user
question, a chain ending at a peer wait, a removed first-hop target, an
unknown target due six hours after its wait started, and a direct external
wait. The first two chains carry a `wait.root` object the current board-tidy
script does not read; the script must ignore it.
