# v0.0.1 data directory

`data/` is the data directory the published v0.0.1 image, `dbblackdiamond/thoth:3b1af0c`,
wrote on 2026-12-08 (Docker on macOS, arm64). `tests/collections.rs`
`a_data_directory_v0_0_1_wrote_opens_with_its_collection_and_documents` opens a copy of it with
today's Server: the first start converts it and removes `catalog-000001`, so never open it in
place.

Made as the README's quick start does, with the image pinned and other host ports:

```bash
mkdir -p keys data
( umask 077; openssl rand -hex 32 > keys/management.keys; : > keys/document.keys )
docker run -d --name thoth-v001 --user "$(id -u):$(id -g)" \
  -v "$PWD/data:/var/lib/thoth/data" -v "$PWD/keys:/etc/thoth/keys:ro" \
  -p 18080:8080 -p 127.0.0.1:18081:8081 dbblackdiamond/thoth:3b1af0c
KEY=$(head -1 keys/management.keys)
API=http://127.0.0.1:18080/v1/tenants/default
# The README's Collection create, its two documents (a1, a2) and its search, the search
# repeated until it found a1 (indexed_seq 4).
docker kill --signal=SIGTERM thoth-v001 && docker wait thoth-v001
```

One change after: fjall preallocates its journal, `directories/0.jnl`, to 64 MiB of zeros past
its 482 bytes of entries. It is cut to 4096 bytes (`truncate -s 4096`): fjall's own open reads
the entries and truncates the file at the end of the last one, so it reads the same. The
directory is 28 KB.
