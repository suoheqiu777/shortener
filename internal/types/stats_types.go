package types

type StatsRequest struct {
	ShortUrl string `path:"shortUrl"`
}

type StatsResponse struct {
	ShortUrl string `json:"short_url"`
	LongUrl  string `json:"long_url,omitempty"`
	Clicks   int64  `json:"clicks"`
}
