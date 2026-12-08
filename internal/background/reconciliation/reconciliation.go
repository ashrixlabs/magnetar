package reconciliation

import (
	"time"
)

type IssueKind string



const (
	IssueMissingObject      IssueKind = "MISSING_OBJECT"
	IssueInvalidObjectKey   IssueKind = "INVALID_OBJECT_KEY"
	IssueObjectSizeMismatch IssueKind = "OBJECT_SIZE_MISMATCH"
	IssueObjectHashMismatch IssueKind = "OBJECT_HASH_MISMATCH"
	IssueObjectKeyMismatch  IssueKind = "OBJECT_KEY_MISMATCH"
	IssueOrphanObject       IssueKind = "ORPHAN_OBJECT"
)

type Issue struct {
	Kind       IssueKind
	ObjectKey  string
	SHA256     string
	Detail     string
	DetectedAt time.Time
}

type Result struct {
	DatabaseObjectsScanned int
	S3ObjectsScanned       int
	IssuesFound            int
}
