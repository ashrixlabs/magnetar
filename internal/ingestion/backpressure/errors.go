package backpressure

import "errors"

var (
	ErrUploadBackpressure     = errors.New("upload capacity exhausted")
	ErrUploadSessionBusy      = errors.New("upload session is busy")
	ErrStagingQuotaExceeded   = errors.New("staging capacity exhausted")
	ErrInvalidLimiterKey      = errors.New("invalid limiter key")
	ErrInvalidQuota           = errors.New("invalid staging quota")
	ErrInvalidAdmissionConfig = errors.New("invalid upload admission configuration")
)
