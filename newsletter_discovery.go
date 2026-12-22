// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/types"
)

func validateNewsletterDirectoryView(view types.NewsletterDirectoryView) (types.NewsletterDirectoryView, error) {
	if view == "" {
		return types.NewsletterDirectoryViewRecommended, nil
	}
	switch view {
	case types.NewsletterDirectoryViewRecommended,
		types.NewsletterDirectoryViewNew,
		types.NewsletterDirectoryViewPopular,
		types.NewsletterDirectoryViewFeatured,
		types.NewsletterDirectoryViewTrending:
		return view, nil
	default:
		return "", fmt.Errorf("unsupported newsletter directory view %q", view)
	}
}

func normalizeNewsletterDirectoryCategories(categories []types.NewsletterDirectoryCategory) ([]types.NewsletterDirectoryCategory, error) {
	if len(categories) == 0 {
		return []types.NewsletterDirectoryCategory{}, nil
	}
	out := make([]types.NewsletterDirectoryCategory, len(categories))
	for i, cat := range categories {
		switch cat {
		case types.NewsletterDirectoryCategoryBusiness,
			types.NewsletterDirectoryCategoryEntertainment,
			types.NewsletterDirectoryCategoryLifestyle,
			types.NewsletterDirectoryCategoryNews,
			types.NewsletterDirectoryCategoryOrganizations,
			types.NewsletterDirectoryCategoryPeople,
			types.NewsletterDirectoryCategorySports,
			types.NewsletterDirectoryCategorySpecialEvents,
			types.NewsletterDirectoryCategorySpecialEvents2,
			types.NewsletterDirectoryCategorySpecialEvents3,
			types.NewsletterDirectoryCategorySpecialEvents4,
			types.NewsletterDirectoryCategorySpecialEvents5:
			out[i] = cat
		default:
			return nil, fmt.Errorf("unsupported newsletter directory category %q", cat)
		}
	}
	return out, nil
}

func normalizeStringSlice(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

// GetNewsletterDirectoryListParams configures a channel directory list query.
type GetNewsletterDirectoryListParams struct {
	View                types.NewsletterDirectoryView
	CountryCodes        []string
	Categories          []types.NewsletterDirectoryCategory
	Limit               int
	StartCursor         string
	FetchStatusMetadata bool
}

type newsletterDirectoryListVariables struct {
	Input               newsletterDirectoryListInput `json:"input"`
	FetchStatusMetadata bool                         `json:"fetch_status_metadata"`
}

type newsletterDirectoryListInput struct {
	View        types.NewsletterDirectoryView  `json:"view"`
	Filters     newsletterDirectoryListFilters `json:"filters"`
	Limit       int                            `json:"limit,omitempty"`
	StartCursor *string                        `json:"start_cursor,omitempty"`
}

type newsletterDirectoryListFilters struct {
	CountryCodes []string                            `json:"country_codes"`
	Categories   []types.NewsletterDirectoryCategory `json:"categories"`
}

// GetNewsletterDirectoryList lists public channels from the WhatsApp channel directory.
func (cli *Client) GetNewsletterDirectoryList(ctx context.Context, params *GetNewsletterDirectoryListParams) (*types.NewsletterDirectoryPage, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	var p GetNewsletterDirectoryListParams
	if params != nil {
		p = *params
	}
	view, err := validateNewsletterDirectoryView(p.View)
	if err != nil {
		return nil, err
	}
	if p.Limit < 0 {
		return nil, fmt.Errorf("newsletter directory limit must be non-negative")
	}
	categories, err := normalizeNewsletterDirectoryCategories(p.Categories)
	if err != nil {
		return nil, err
	}
	input := newsletterDirectoryListInput{
		View: view,
		Filters: newsletterDirectoryListFilters{
			CountryCodes: normalizeStringSlice(p.CountryCodes),
			Categories:   categories,
		},
		Limit: p.Limit,
	}
	if p.StartCursor != "" {
		cursor := p.StartCursor
		input.StartCursor = &cursor
	}
	binding, ok := mex.Lookup(mex.NewsletterDirectoryList)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterDirectoryList MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterDirectoryListVariables{
		Input:               input,
		FetchStatusMetadata: p.FetchStatusMetadata,
	})
	if err != nil {
		return nil, fmt.Errorf("get newsletter directory list: %w", err)
	}
	var resp struct {
		Directory *types.NewsletterDirectoryPage `json:"xwa2_newsletters_directory_list"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter directory list response: %w", err)
	}
	if resp.Directory == nil {
		return nil, fmt.Errorf("newsletter directory list response is missing xwa2_newsletters_directory_list")
	}
	if resp.Directory.Newsletters == nil {
		return nil, fmt.Errorf("newsletter directory list response is missing result")
	}
	return resp.Directory, nil
}

// SearchNewsletterDirectoryParams configures a channel directory search query.
type SearchNewsletterDirectoryParams struct {
	SearchText          string
	Categories          []types.NewsletterDirectoryCategory
	Limit               int
	StartCursor         string
	FetchStatusMetadata bool
}

type newsletterDirectorySearchVariables struct {
	Input               newsletterDirectorySearchInput `json:"input"`
	FetchStatusMetadata bool                           `json:"fetch_status_metadata"`
}

type newsletterDirectorySearchInput struct {
	SearchText  string                              `json:"search_text"`
	Categories  []types.NewsletterDirectoryCategory `json:"categories"`
	Limit       int                                 `json:"limit,omitempty"`
	StartCursor *string                             `json:"start_cursor,omitempty"`
}

// SearchNewsletterDirectory searches public channels in the WhatsApp channel directory.
func (cli *Client) SearchNewsletterDirectory(ctx context.Context, params SearchNewsletterDirectoryParams) (*types.NewsletterDirectoryPage, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if strings.TrimSpace(params.SearchText) == "" {
		return nil, fmt.Errorf("newsletter directory search text must not be empty")
	}
	if params.Limit < 0 {
		return nil, fmt.Errorf("newsletter directory search limit must be non-negative")
	}
	categories, err := normalizeNewsletterDirectoryCategories(params.Categories)
	if err != nil {
		return nil, err
	}
	input := newsletterDirectorySearchInput{
		SearchText: params.SearchText,
		Categories: categories,
		Limit:      params.Limit,
	}
	if params.StartCursor != "" {
		cursor := params.StartCursor
		input.StartCursor = &cursor
	}
	binding, ok := mex.Lookup(mex.NewsletterDirectorySearch)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterDirectorySearch MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterDirectorySearchVariables{
		Input:               input,
		FetchStatusMetadata: params.FetchStatusMetadata,
	})
	if err != nil {
		return nil, fmt.Errorf("search newsletter directory: %w", err)
	}
	var resp struct {
		Search *types.NewsletterDirectoryPage `json:"xwa2_newsletters_directory_search"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter directory search response: %w", err)
	}
	if resp.Search == nil {
		return nil, fmt.Errorf("newsletter directory search response is missing xwa2_newsletters_directory_search")
	}
	if resp.Search.Newsletters == nil {
		return nil, fmt.Errorf("newsletter directory search response is missing result")
	}
	return resp.Search, nil
}

// GetNewsletterDirectoryCategoriesPreviewParams configures a channel directory category preview query.
type GetNewsletterDirectoryCategoriesPreviewParams struct {
	Categories          []types.NewsletterDirectoryCategory
	CountryCode         string
	PerCategoryLimit    int
	FetchStatusMetadata bool
}

type newsletterDirectoryCategoriesPreviewVariables struct {
	Input               newsletterDirectoryCategoriesPreviewInput `json:"input"`
	FetchStatusMetadata bool                                      `json:"fetch_status_metadata"`
}

type newsletterDirectoryCategoriesPreviewInput struct {
	Categories       []types.NewsletterDirectoryCategory `json:"categories"`
	CountryCode      string                              `json:"country_code,omitempty"`
	PerCategoryLimit int                                 `json:"per_category_limit,omitempty"`
}

// GetNewsletterDirectoryCategoriesPreview fetches channel previews grouped by directory category.
func (cli *Client) GetNewsletterDirectoryCategoriesPreview(ctx context.Context, params *GetNewsletterDirectoryCategoriesPreviewParams) ([]*types.NewsletterDirectoryCategoryPreview, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	var p GetNewsletterDirectoryCategoriesPreviewParams
	if params != nil {
		p = *params
	}
	if p.PerCategoryLimit < 0 {
		return nil, fmt.Errorf("newsletter directory per-category limit must be non-negative")
	}
	categories, err := normalizeNewsletterDirectoryCategories(p.Categories)
	if err != nil {
		return nil, err
	}
	binding, ok := mex.Lookup(mex.NewsletterDirectoryCategoriesPreview)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterDirectoryCategoriesPreview MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterDirectoryCategoriesPreviewVariables{
		Input: newsletterDirectoryCategoriesPreviewInput{
			Categories:       categories,
			CountryCode:      p.CountryCode,
			PerCategoryLimit: p.PerCategoryLimit,
		},
		FetchStatusMetadata: p.FetchStatusMetadata,
	})
	if err != nil {
		return nil, fmt.Errorf("get newsletter directory categories preview: %w", err)
	}
	var resp struct {
		Preview *struct {
			Result []*types.NewsletterDirectoryCategoryPreview `json:"result"`
		} `json:"xwa2_newsletters_directory_category_preview"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter directory categories preview response: %w", err)
	}
	if resp.Preview == nil {
		return nil, fmt.Errorf("newsletter directory categories preview response is missing xwa2_newsletters_directory_category_preview")
	}
	if resp.Preview.Result == nil {
		return nil, fmt.Errorf("newsletter directory categories preview response is missing result")
	}
	return resp.Preview.Result, nil
}

// GetSimilarNewslettersParams configures a similar-channels query.
type GetSimilarNewslettersParams struct {
	CountryCodes        []string
	Limit               int
	FetchStatusMetadata bool
}

type newsletterSimilarVariables struct {
	Input               newsletterSimilarInput `json:"input"`
	FetchStatusMetadata bool                   `json:"fetch_status_metadata"`
}

type newsletterSimilarInput struct {
	NewsletterID string   `json:"newsletter_id"`
	Limit        int      `json:"limit,omitempty"`
	CountryCodes []string `json:"country_codes"`
}

// GetSimilarNewsletters returns channels similar to the given channel.
func (cli *Client) GetSimilarNewsletters(ctx context.Context, jid types.JID, params *GetSimilarNewslettersParams) ([]*types.NewsletterMetadata, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	var p GetSimilarNewslettersParams
	if params != nil {
		p = *params
	}
	if p.Limit < 0 {
		return nil, fmt.Errorf("similar newsletters limit must be non-negative")
	}
	binding, ok := mex.Lookup(mex.NewsletterSimilar)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterSimilar MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterSimilarVariables{
		Input: newsletterSimilarInput{
			NewsletterID: jid.String(),
			Limit:        p.Limit,
			CountryCodes: normalizeStringSlice(p.CountryCodes),
		},
		FetchStatusMetadata: p.FetchStatusMetadata,
	})
	if err != nil {
		return nil, fmt.Errorf("get similar newsletters: %w", err)
	}
	var resp struct {
		Similar *struct {
			Result []*types.NewsletterMetadata `json:"result"`
		} `json:"xwa2_newsletters_similar"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode similar newsletters response: %w", err)
	}
	if resp.Similar == nil {
		return nil, fmt.Errorf("similar newsletters response is missing xwa2_newsletters_similar")
	}
	if resp.Similar.Result == nil {
		return nil, fmt.Errorf("similar newsletters response is missing result")
	}
	return resp.Similar.Result, nil
}
