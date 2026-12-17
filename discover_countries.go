package main

import "strings"

// productionCountryAliases maps the app's 36 supported ISO-3166-1 alpha-2
// country options to all accepted production_countries labels stored across
// TMDB, Kaggle, and ISO-3166 datasets. The first entry is the canonical
// display name; unknown labels are never coerced.
var productionCountryAliases = map[string][]string{
	"AR": {"Argentina", "AR"},
	"AU": {"Australia", "AU"},
	"AT": {"Austria", "AT"},
	"BE": {"Belgium", "BE"},
	"BR": {"Brazil", "BR"},
	"CA": {"Canada", "CA"},
	"CN": {"China", "CN"},
	"DK": {"Denmark", "DK"},
	"EG": {"Egypt", "EG"},
	"FI": {"Finland", "FI"},
	"FR": {"France", "FR"},
	"DE": {"Germany", "DE"},
	"HK": {"Hong Kong", "Hong Kong SAR China", "HK"},
	"IN": {"India", "IN"},
	"IR": {"Iran", "Iran, Islamic Republic of", "IR"},
	"IE": {"Ireland", "IE"},
	"IL": {"Israel", "IL"},
	"IT": {"Italy", "IT"},
	"JP": {"Japan", "JP"},
	"MX": {"Mexico", "MX"},
	"NL": {"Netherlands", "NL"},
	"NZ": {"New Zealand", "NZ"},
	"NG": {"Nigeria", "NG"},
	"NO": {"Norway", "NO"},
	"PL": {"Poland", "PL"},
	"RU": {"Russia", "Russian Federation", "RU"},
	"ZA": {"South Africa", "ZA"},
	"KR": {"South Korea", "Republic of Korea", "Korea, Republic of", "KR"},
	"ES": {"Spain", "ES"},
	"SE": {"Sweden", "SE"},
	"CH": {"Switzerland", "CH"},
	"TW": {"Taiwan", "Taiwan, Province of China", "TW"},
	"TH": {"Thailand", "TH"},
	"TR": {"Turkey", "Türkiye", "TR"},
	"GB": {"United Kingdom", "UK", "GB"},
	"US": {"United States of America", "United States", "USA", "US"},
}

type productionCountryEntry struct {
	code string
	name string
}

var productionCountryByAlias = buildProductionCountryAliasIndex()

func buildProductionCountryAliasIndex() map[string]productionCountryEntry {
	index := make(map[string]productionCountryEntry, len(productionCountryAliases)*3)
	for code, aliases := range productionCountryAliases {
		if len(aliases) == 0 {
			continue
		}
		entry := productionCountryEntry{code: code, name: aliases[0]}
		index[strings.ToLower(code)] = entry
		for _, alias := range aliases {
			trimmed := strings.TrimSpace(alias)
			if trimmed == "" {
				continue
			}
			index[strings.ToLower(trimmed)] = entry
		}
	}
	return index
}

func productionCountryCanonicalLabel(code string) (string, bool) {
	aliases, ok := productionCountryAliases[code]
	if !ok || len(aliases) == 0 {
		return "", false
	}
	return aliases[0], true
}

func productionCountryDetails(names []string) []map[string]any {
	result := make([]map[string]any, 0, len(names))
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		entry, ok := productionCountryByAlias[strings.ToLower(strings.TrimSpace(name))]
		if !ok || seen[entry.code] {
			continue
		}
		seen[entry.code] = true
		result = append(result, map[string]any{"iso_3166_1": entry.code, "name": entry.name})
	}
	return result
}
