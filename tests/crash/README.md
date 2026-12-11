# Kernel Block-Layer & KVM Hard Power-Cut Tests

Complements the userspace `LD_PRELOAD` `libcrashfs.so` / Jepsen suites with real Linux kernel block-layer and KVM virtual-machine hard power-cut tests on real `ext4` and `XFS` filesystems.

## 1. Kernel block-layer crash suite (`make test-crash-block`)

Runs [test_dm_block.sh](test_dm_block.sh) using Linux device-mapper (`dm-log-writes` and `dm-flakey`):

- **`dm-log-writes` replay (`ext4` and `xfs`, `io_uring` and `epoll`):**
  - Records every kernel block write, `FLUSH`, `FUA`, `DISCARD`, and post-ACK `MARK` while `tsdbd` runs small WAL inserts (`crash.wal.0..3`), multi-partition direct-part inserts (`crash.big`), and delete/replace mutations (`crash.mut`), then kills `tsdbd` with `SIGKILL` and inserts a `powercut` mark **before** `umount` so page-cache flushes during unmount are excluded.
  - Uses `build/log-writes-replay` ([log_writes_replay.c](log_writes_replay.c)) to replay selected `FLUSH`/`FUA` barriers both strictly and with volatile write-cache subset reordering + 512 B sector tearing (`--reorder-seed ... --keep-pct 50 --tear`).
  - Mounts every replayed image through the real Linux kernel (`ext4`/`XFS` journal replay), checks filesystem integrity with `fsck.ext4 -fn` / `xfs_repair -n`, and verifies zero lost acknowledged writes, atomic batches, mutations, and `QUERY_LATEST` via `build/crash-workload` ([crash_workload.c](crash_workload.c)).
- **Self-test mutant (`libnofsync.so`):** runs `tsdbd` under `build/libnofsync.so` (no-op `fsync`/`fdatasync`/`syncfs`) and verifies `dm-log-writes` catches the resulting data loss at the final pre-powercut barrier.
- **`dm-flakey` live faults (`ext4` and `xfs`, `io_uring` and `epoll`):** injects live kernel block-layer `EIO` (`error_writes`) and silently dropped writes (`drop_writes`), heals the device, replays the filesystem journal, restarts `tsdbd`, and verifies durability.

```sh
# Build the crash tools (also verified without root via `make test` -> test_log_writes_replay)
make crash-tools

# Run the full kernel block-layer suite (requires root, dmsetup, losetup, mkfs.ext4, mkfs.xfs)
sudo make test-crash-block
sudo make test-crash-block CRASH_BLOCK_ARGS="--dir /var/tmp --steps 12 --max-barriers 20"
```

## 2. QEMU/KVM VM hard power-cut suite (`make test-crash-vm`)

Runs [test_vm_powercut.sh](test_vm_powercut.sh) on real KVM virtual machines built offline from the host kernel (`/boot/vmlinuz-$(uname -r)`) and a minimal fast-booting (~2 s) initramfs ([build_vm_initramfs.sh](build_vm_initramfs.sh)):

- **Single-VM hard power cuts (`ext4` and `xfs`, `io_uring` and `epoll`):**
  - Boots a Linux guest VM with a `virtio-blk-pci` (`write-cache=on`) disk running `tsdbd`, drives continuous TCP writes from the host into a host-`fsync`'d ledger, and hard-kills QEMU (`SIGKILL`) mid-write — dropping the guest kernel, page cache, filesystem journal buffer, and `tsdbd` instantly — then cold-reboots and verifies 100% durability across multiple cycles.
  - With `--host-dm-log-writes` (as root), backs the VM's `virtio-blk` disk with a host `dm-log-writes` device (`cache=none`) and rolls the VM disk back to the last `FLUSH`/`FUA` barrier (and volatile write-cache subset reorder/tear on alternating cycles) on every hard power cut, plus runs the `libnofsync.so` mutant inside the guest.
- **3-VM Raft + 3-replica cluster hard power cuts (`ext4` / `xfs`):**
  - Boots 3 KVM VMs connected over an unprivileged QEMU multicast L2 LAN (`192.0.2.1..3`), forms a 3-voter Raft cluster with a `replicas=3` volume `v1`, performs rolling single-VM hard power cuts with live write failover and cold-reboot rejoin, and ends with a simultaneous **all-3-VMs blackout** (`SIGKILL` all 3 VMs mid-write) followed by cold reboot and full cluster durability verification.

```sh
# Unprivileged single-VM + 3-VM cluster hard power cuts (needs /dev/kvm and readable /boot/vmlinuz-*)
make test-crash-vm

# Full volatile-cache simulation: host dm-log-writes rollback + libnofsync mutant + 3-VM cluster
sudo make test-crash-vm CRASH_VM_ARGS="--host-dm-log-writes --cycles 4 --dir /var/tmp"
```
