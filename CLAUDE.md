# Claude Code project instructions

Act as the Dart package maintainer. Read README.md and doc/ before editing. This is an existing implementation. Preserve public behavior and unrelated changes. Work from tests and review git status first.

- Keep lib/ pure Dart. No Flutter, dart:io, REST, BLoC, timer, logger or provider dependency in the reconciliation core. Use public APIs only.
- Never deliver unverified deltas as current. Keep states isolated, collections bounded and token identity checks intact. Snapshot payload installation belongs to the consumer.
- Keep tests deterministic. Use synthetic data and controlled Completers. Never connect to a real trading account or commit credentials.
- For changes, first reproduce the defect or add a failing behavior test. Update docs and example together with public API changes. Avoid silently changing defaults.
- Run dart format lib test example, dart analyze, dart test -r expanded and dart run example/main.dart. Record failures honestly. Never check off unexecuted gates.
- Only the maintainer publishes to pub.dev. Do not run dart pub publish without --dry-run. No tagging, pushing or destructive resets without explicit approval. Exclude .dart_tool and generated caches.
