# Observation clock receipt file handling

`qualify_public_observation_clock.py` retains a canonical, bounded receipt
using exclusive creation relative to an opened immediate parent directory.
The output must have mode 0600 and caller ownership. The writer syncs the
file, rereads the exact bytes, syncs the parent and checks named identities
before returning its digest. Failures preserve any partial or ambiguous
output for inspection; use a new path for a retry.

Offline replay requires an independently selected digest and a bounded,
singly linked regular file. It compares leaf and parent identities around
the read and refuses symlink leaves and immediate parents. Existing
canonical replay and selected clock source checks remain unchanged.
Use trusted immutable directories, ancestors and inputs. These checks do
not constitute an atomic filesystem snapshot, authenticate the NTP
server, establish continuous clock accuracy or authorize trading. A
restrictive umask may cause publication refusal. No network probe is
performed by the offline verification tests.

Run the synthetic tests with:

```sh
python3 -m unittest discover -s scripts -p test_qualify_public_observation_clock.py -v
```
