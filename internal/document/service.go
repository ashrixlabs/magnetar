package document

// import (
// 	"context"
// 	"errors"
// 	"strings"
// )


// var (
// 	ErrInvalidDocument = errors.New("invalid document")
// 	ErrNotFound = errors.New("document not found")
// )

// type Service struct {
// 	repo Repository
// }


// func NewService(repo Repository) *Service {
// 	return &Service{
// 		repo: repo,
// 	}
// }

// func (s *Service) Register(ctx context.Context, doc Document) error {
// 	if ctx.Err() != nil {
// 		return ctx.Err()
// 	}

// 	if strings.TrimSpace(doc.Filename) == "" {
// 		return ErrInvalidDocument
// 	}

// 	if doc.Size < 0 {
// 		return ErrInvalidDocument
// 	}

// 	if strings.TrimSpace(doc.ContentType) == "" {
// 		return ErrInvalidDocument
// 	}

// 	return s.repo.Create(ctx, doc)
// }

// func (s *Service) Get(ctx context.Context, id string) (Document, error) {
// 	if ctx.Err() != nil {
// 		return Document{}, ctx.Err()
// 	}

// 	if strings.TrimSpace(id) == ""{
// 		return Document{}, ErrInvalidDocument
// 	}
// 	return s.repo.GetByID(ctx, id)
// }