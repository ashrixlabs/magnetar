package ingestion

import (
	"errors"

	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
)

type UploadAdmissionConfig = backpressure.UploadAdmissionConfig
type UploadAdmission = backpressure.UploadAdmission
type UploadMetrics = backpressure.UploadMetrics
type UploadMetricsSnapshot = backpressure.UploadMetricsSnapshot
type StagingQuota = backpressure.StagingQuota
type QuotaReservation = backpressure.QuotaReservation

func NewUploadAdmission(cfg UploadAdmissionConfig, metrics *UploadMetrics) (*UploadAdmission, error) {
	admission, err := backpressure.NewUploadAdmission(cfg, metrics)
	if errors.Is(err, backpressure.ErrInvalidAdmissionConfig) {
		return nil, ErrInvalidUploadRequest
	}
	return admission, err
}

func NewStagingQuota(maxBytes, initialBytes int64) (*StagingQuota, error) {
	return backpressure.NewStagingQuota(maxBytes, initialBytes)
}

var (
	ErrUploadBackpressure     = backpressure.ErrUploadBackpressure
	ErrUploadSessionBusy      = backpressure.ErrUploadSessionBusy
	ErrStagingQuotaExceeded   = backpressure.ErrStagingQuotaExceeded
	ErrInvalidLimiterKey      = backpressure.ErrInvalidLimiterKey
	ErrInvalidQuota           = backpressure.ErrInvalidQuota
	ErrInvalidAdmissionConfig = backpressure.ErrInvalidAdmissionConfig
)
