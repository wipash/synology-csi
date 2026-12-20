package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"

	"github.com/SynologyOpenSource/synology-csi/pkg/dsm/common"
	"github.com/SynologyOpenSource/synology-csi/pkg/dsm/service"
	"github.com/SynologyOpenSource/synology-csi/pkg/dsm/webapi"
)

type snapshotDSM struct {
	calls, creates, deletes       atomic.Int32
	created                       atomic.Bool
	partial, unavailable, omitLUN bool
	listFailure, getFailure       bool
	goneLUN                       string
	bulkError                     int
}

func (d *snapshotDSM) controller(t *testing.T, n int) *controllerServer {
	t.Helper()
	var luns []webapi.LunInfo
	var mappings []webapi.MappedLun
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("lun-%d", i)
		luns = append(luns, webapi.LunInfo{Uuid: id, Name: "k8s-csi-" + id})
		mappings = append(mappings, webapi.MappedLun{LunUuid: id})
	}
	luns = append(luns, webapi.LunInfo{Uuid: "manual", Name: "other"}, webapi.LunInfo{Uuid: "detached", Name: "k8s-csi-detached"})
	mappings = append(mappings, webapi.MappedLun{LunUuid: "manual"})
	snap := webapi.SnapshotInfo{Uuid: "snap", Name: "backup", ParentUuid: "lun-0", Status: "Healthy", TotalSize: 4096, CreateTime: 1234}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		data := map[string]any{}
		d.calls.Add(1)
		switch q.Get("api") + "." + q.Get("method") {
		case "SYNO.API.Auth.login":
			data["sid"] = "session"
		case "SYNO.Core.System.info":
		case "SYNO.Core.Share.list":
			data["shares"] = []any{}
		case "SYNO.Core.ISCSI.Target.list":
			data["targets"] = []webapi.TargetInfo{{MappedLuns: mappings}}
		case "SYNO.Core.ISCSI.LUN.list":
			if d.listFailure {
				http.Error(w, "DSM busy", http.StatusServiceUnavailable)
				return
			}
			data["luns"] = luns
			if d.goneLUN != "" {
				var listed []webapi.LunInfo
				for _, lun := range luns {
					if lun.Uuid != d.goneLUN {
						listed = append(listed, lun)
					}
				}
				data["luns"] = listed
			} else if d.omitLUN {
				data["luns"] = luns[1:]
			}
		case "SYNO.Core.ISCSI.LUN.get":
			if d.getFailure {
				http.Error(w, "DSM busy", http.StatusServiceUnavailable)
				return
			}
			if d.goneLUN != "" && q.Get("uuid") == strconv.Quote(d.goneLUN) {
				fmt.Fprint(w, `{"success":false,"error":{"code":18990531}}`)
				return
			}
			for _, lun := range luns {
				if q.Get("uuid") == strconv.Quote(lun.Uuid) {
					data["lun"] = lun
				}
			}
		case "SYNO.Core.ISCSI.LUN.list_snapshot":
			if d.unavailable {
				http.Error(w, "DSM busy", http.StatusServiceUnavailable)
				return
			}
			parent := q.Get("src_lun_uuid")
			snapshots := []webapi.SnapshotInfo{}
			if parent == "" {
				if d.bulkError != 0 {
					fmt.Fprintf(w, `{"success":false,"error":{"code":%d}}`, d.bulkError)
					return
				}
				snapshots = append(snapshots,
					webapi.SnapshotInfo{Uuid: "unmanaged", ParentUuid: "manual", Name: "backup"},
					webapi.SnapshotInfo{Uuid: "unmapped", ParentUuid: "detached", Name: "backup"},
				)
			}
			if d.created.Load() && (parent == "" || parent == strconv.Quote(snap.ParentUuid)) {
				snapshots = append(snapshots, snap)
			}
			data["count"] = len(snapshots)
			if d.partial && parent == "" {
				snapshots = snapshots[:1]
			}
			data["snapshots"] = snapshots
		case "SYNO.Core.ISCSI.LUN.take_snapshot":
			d.creates.Add(1)
			d.created.Store(true)
			data["snapshot_uuid"] = snap.Uuid
		case "SYNO.Core.ISCSI.LUN.get_snapshot":
			if q.Get("snapshot_uuid") != strconv.Quote(snap.Uuid) {
				t.Error("wrong snapshot UUID")
			}
			data["snapshot"] = snap
		case "SYNO.Core.ISCSI.LUN.delete_snapshot":
			if q.Get("snapshot_uuid") != strconv.Quote(snap.Uuid) {
				t.Error("wrong snapshot UUID")
			}
			d.deletes.Add(1)
			d.created.Store(false)
		default:
			t.Errorf("unexpected DSM request %s.%s", q.Get("api"), q.Get("method"))
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	addr := server.Listener.Addr().(*net.TCPAddr)
	svc := service.NewDsmService()
	if err := svc.AddDsm(common.ClientInfo{Host: addr.IP.String(), Port: addr.Port}); err != nil {
		t.Fatal(err)
	}
	d.calls.Store(0)
	return &controllerServer{dsmService: svc}
}

func TestSnapshotInventoryCost(t *testing.T) {
	ctx := context.Background()
	for _, n := range []int{1, 94} {
		t.Run(fmt.Sprintf("%d-LUNs", n), func(t *testing.T) {
			d := &snapshotDSM{}
			cs := d.controller(t, n)
			req := &csi.CreateSnapshotRequest{Name: "backup", SourceVolumeId: "lun-0"}
			resp, err := cs.CreateSnapshot(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			snap := resp.GetSnapshot()
			if snap.GetSnapshotId() != "snap" || snap.GetSourceVolumeId() != "lun-0" || !snap.GetReadyToUse() || snap.GetSizeBytes() != 4096 {
				t.Fatalf("unexpected snapshot %v", snap)
			}
			createCalls := d.calls.Swap(0)
			del := &csi.DeleteSnapshotRequest{SnapshotId: snap.SnapshotId}
			if _, err := cs.DeleteSnapshot(ctx, del); err != nil {
				t.Fatal(err)
			}
			deleteCalls := d.calls.Swap(0)
			t.Logf("DSM requests: create=%d delete=%d", createCalls, deleteCalls)
			if createCalls > 9 || deleteCalls > 5 {
				t.Error("snapshot operations exceeded their DSM request budgets")
			}
			if _, err := cs.DeleteSnapshot(ctx, del); err != nil || d.deletes.Load() != 1 {
				t.Fatalf("repeat delete: %v, deletes=%d", err, d.deletes.Load())
			}
		})
	}
}

func TestSnapshotInventoryIdempotency(t *testing.T) {
	ctx := context.Background()
	for name, d := range map[string]*snapshotDSM{
		"bulk":                      {},
		"truncated snapshot list":   {partial: true},
		"missing mapped LUN":        {omitLUN: true},
		"parent required":           {bulkError: 101},
		"missing parameter":         {bulkError: 114},
		"unrelated LUN disappeared": {goneLUN: "lun-1"},
	} {
		t.Run(name, func(t *testing.T) {
			d.created.Store(true)
			cs := d.controller(t, 2)
			req := &csi.CreateSnapshotRequest{Name: "backup", SourceVolumeId: "lun-0"}
			resp, err := cs.CreateSnapshot(ctx, req)
			if err != nil || resp.GetSnapshot().GetSnapshotId() != "snap" {
				t.Fatalf("retry: %v, %v", resp, err)
			}
			req.SourceVolumeId = "lun-1"
			_, err = cs.CreateSnapshot(ctx, req)
			wantCode(t, err, codes.AlreadyExists)
			if d.creates.Load() != 0 {
				t.Fatal("duplicate snapshot created")
			}
			listed, err := cs.ListSnapshots(ctx, &csi.ListSnapshotsRequest{})
			if err != nil || len(listed.GetEntries()) != 1 || listed.Entries[0].Snapshot.SnapshotId != "snap" {
				t.Fatalf("snapshot list includes unrelated snapshots or misses a managed one: %v, %v", listed, err)
			}
			for _, id := range []string{"unmanaged", "unmapped"} {
				if _, err := cs.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: id}); err != nil || d.deletes.Load() != 0 {
					t.Fatalf("delete outside managed inventory: %v, deletes=%d", err, d.deletes.Load())
				}
			}
		})
	}
}

func TestSnapshotInventoryUnavailable(t *testing.T) {
	for name, d := range map[string]*snapshotDSM{
		"list snapshots":  {unavailable: true},
		"list LUNs":       {listFailure: true},
		"get omitted LUN": {omitLUN: true, getFailure: true},
		"DSM busy":        {bulkError: 109},
	} {
		t.Run(name, func(t *testing.T) {
			cs := d.controller(t, 2)
			ctx := context.Background()
			_, err := cs.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{Name: "backup", SourceVolumeId: "lun-0"})
			wantCode(t, err, codes.Unavailable)
			_, err = cs.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: "snap"})
			wantCode(t, err, codes.Unavailable)
			_, err = cs.ListSnapshots(ctx, &csi.ListSnapshotsRequest{})
			wantCode(t, err, codes.Unavailable)
			if d.creates.Load() != 0 || d.deletes.Load() != 0 {
				t.Fatal("changed snapshots with incomplete inventory")
			}
		})
	}
}

func TestSnapshotWhileAnotherMappedLUNDisappears(t *testing.T) {
	d := &snapshotDSM{goneLUN: "lun-1"}
	cs := d.controller(t, 2)
	ctx := context.Background()
	if vol, err := cs.dsmService.GetVolume("lun-1"); err != nil || vol != nil {
		t.Fatalf("expected confirmed absence, got %v, %v", vol, err)
	}
	resp, err := cs.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{Name: "backup", SourceVolumeId: "lun-0"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = cs.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: resp.GetSnapshot().GetSnapshotId()})
	if err != nil || d.creates.Load() != 1 || d.deletes.Load() != 1 {
		t.Fatalf("create/delete: %v, creates=%d deletes=%d", err, d.creates.Load(), d.deletes.Load())
	}
}
