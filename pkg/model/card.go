package model

type Card struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Set       CardSet   `json:"set"`
	Rarity    string    `json:"rarity"`
	Images    CardImage `json:"images"`
	TCGPlayer TCGPlayer `json:"tcgplayer"`
	UpdatedAt string    `json:"updatedAt"`
}

type CardSet struct {
	ID     string    `json:"id"`
	Name   string    `json:"name"`
	Series string    `json:"series"`
	Images SetImages `json:"images"`
}

type SetImages struct {
	Logo   string `json:"logo"`
	Symbol string `json:"symbol"`
}

type CardImage struct {
	Small string `json:"small"`
}

type TCGPlayer struct {
	Prices map[string]TCGPrice `json:"prices"`
}

type TCGPrice struct {
	Market float64 `json:"market"`
	// Add other price fields if needed
}
