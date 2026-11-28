//go:build windows

package stephandlers

import (
	"testing"
	"unsafe"
)

// TestJobStructLayoutArchAnchor pins the JOBOBJECT_BASIC_LIMIT_INFORMATION
// mirror against the published Win32 layout (SDK / wine winnt.h): eight
// 8-byte strides (two LARGE_INTEGERs, padded DWORD LimitFlags, two SIZE_Ts,
// ULONG_PTR Affinity) plus three trailing DWORDs = 64 bytes on amd64/arm64.
// A silent drift here corrupts the SetInformationJobObject payload — the
// anchor turns that regression loud at test time.
func TestJobStructLayoutArchAnchor(t *testing.T) {
	const want = 64
	if got := int(unsafe.Sizeof(jobObjectBasicLimitInfo{})); got != want {
		t.Fatalf("jobObjectBasicLimitInfo is %d bytes, want %d (published Win32 layout drifted?)", got, want)
	}
}
