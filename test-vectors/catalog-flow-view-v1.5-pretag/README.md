# Catalog compact flow views v1.5-pretag

These complete replies of the real `catalog_consumer.check` handler supersede
the two memory keeper samples in [v1.4](../catalog-flow-view-v1.4/README.md). Their
event trigger line now says `runs only when agent is this Fonso` instead of
`runs only when agent is $self`. The other v1.4 samples are unchanged.

`SHA256SUMS` covers this README and the JSON files. To check it:

```sh
(cd test-vectors/catalog-flow-view-v1.5-pretag && shasum -a 256 -c SHA256SUMS)
```

The test compares fresh handler replies with these files byte for byte. To
record them again, run it with a scratch folder and copy the two JSON files:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-view-v1.5-pretag \
  cargo test --locked -p basal-module --lib catalog_flow_view_keeper_v2_full_object_and_real_handler_samples
```
