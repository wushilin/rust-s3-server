# Changelog

## 0.9.2

- Fixed routing for unsupported Object Lock subresources. Bucket `?object-lock`
  and object `?legal-hold` and `?retention` requests return S3
  `501 NotImplemented`. A legal-hold or retention PUT can no longer store its
  XML payload as object data.
- Updated dependencies across the server, CLI, migration tool, and compatibility
  harness. The server and the bundled `rusts3-migrate` 0.1.2 use redb 5.0.0.
- Added a console API replication test with 100 objects per site and stronger
  AWS SDK assertions for version pagination and delete markers.
- Stop the old server and migration tool before opening the same data
  directory with 0.9.2. redb 5 changed Linux file locking.

[Full 0.9.2 release notes](docs/releases/0.9.2.md)

## Earlier releases

- [0.9.1](docs/releases/0.9.1.md)
- [0.9.0](docs/releases/0.9.0.md)
