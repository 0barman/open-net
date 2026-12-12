# LAN IPv4 native collection safety

[LAN IPv4 guide](lan_ipv4.md) · [Library overview](../README.md)

The macOS and Windows collectors read interface and route information during
each LAN query. They leave interfaces, routes, DNS and system proxies unchanged.
They register no callbacks, start no threads and retain no native pointers
between calls.

## macOS

- The `SystemConfiguration` C ABI declarations use the framework's Core
  Foundation reference types. `SCDynamicStoreCreate` receives null callback and
  context pointers. Input strings, arrays and the store remain alive throughout
  their use.
- The collector checks each Create or Copy result for null. A local owner
  releases every acquired object, including on early return. `SCError`
  describes only the most recent native error.
- The array returned by `SCNetworkInterfaceCopyAll` contains `CFType` elements.
  Each element's type is checked against `SCNetworkInterfaceGetTypeID` before
  interface-specific getters are called. The array owns its elements. Strings
  from GetBSDName/GetInterfaceType are checked for null and then retained using
  the get rule.
- Dynamic-store dictionaries come from system APIs; dictionary lookup does not
  accept externally supplied pointers. Values are checked for null, retained
  with the get rule, and checked for the expected dictionary, string or boolean
  type. An unexpected type is not treated as evidence about a link or route.
- Interface-type collection stops with a diagnostic if its array exceeds 65,536
  entries. Dictionary lookups are limited to global IPv4 and interface Link
  keys. Returned data is never executed.

A missing `PrimaryInterface` remains unknown. Failure to read dynamic-store
metadata does not erase an already collected interface type.

## Windows

- The collector calls the Windows IP Helper APIs `GetIfEntry2` and
  `GetIpInterfaceEntry` with initialized, correctly aligned local structures.
  It sets the interface indices and address families before passing writable
  pointers to the APIs.
- `GetIpForwardTable2` receives a valid output pointer. Its result is checked for
  null even after success, then immediately placed under a local RAII owner.
  `FreeMibTable` runs exactly once on both normal and early-return paths.
- `NumEntries` comes from the successfully returned native table header. Counts
  above 65,536 are rejected before reading entries. The trailing slice follows
  the native allocation length, not the Rust declaration's single-element array
  placeholder. It is used only while the table owner remains alive. Safety
  relies on Windows honoring the documented layout and allocation contract.
- Route and interface metrics are added as `u64` to avoid overflowing two `u32`
  values. Each interface metric is queried once by index. If any required
  metric cannot be obtained, the default-route role remains unknown; a partial
  ranking is not presented as complete.
- Physical type, link state and default-route role are independent evidence.
  Native Unknown states remain unknown. A VPN may retain its actual default-route
  role; the recommendation policy separately decides whether to exclude it.

## Interpreting incomplete results

Inspect the [snapshot and candidate fields](lan_ipv4.md#snapshot-and-candidate-fields)
before selecting a local address. An unknown route or link state means the
collector lacks the evidence needed to classify it. Test the selected address
with a peer on the network where the application will run.
