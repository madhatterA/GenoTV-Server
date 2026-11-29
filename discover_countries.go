package main

import "strings"

// productionCountryLabels maps the app's existing ISO country options to the
// exact labels stored in the movie dataset. Unknown labels are never coerced.
var productionCountryLabels = map[string]string{
	"AR": "Argentina", "AU": "Australia", "AT": "Austria", "BE": "Belgium",
	"BR": "Brazil", "CA": "Canada", "CN": "China", "DK": "Denmark",
	"EG": "Egypt", "FI": "Finland", "FR": "France", "DE": "Germany",
	"HK": "Hong Kong", "IN": "India", "IR": "Iran", "IE": "Ireland",
	"IL": "Israel", "IT": "Italy", "JP": "Japan", "MX": "Mexico",
	"NL": "Netherlands", "NZ": "New Zealand", "NG": "Nigeria", "NO": "Norway",
	"PL": "Poland", "RU": "Russia", "ZA": "South Africa", "KR": "South Korea",
	"ES": "Spain", "SE": "Sweden", "CH": "Switzerland", "TW": "Taiwan",
	"TH": "Thailand", "TR": "Turkey", "GB": "United Kingdom",
	"US": "United States of America",
}

func productionCountryDetails(names []string) []map[string]any {
	codeByLabel := make(map[string]string, len(productionCountryLabels))
	for code, label := range productionCountryLabels {
		codeByLabel[label] = code
	}
	result := make([]map[string]any, 0, len(names))
	for _, name := range names {
		code, ok := codeByLabel[strings.TrimSpace(name)]
		if ok {
			result = append(result, map[string]any{"iso_3166_1": code, "name": name})
		}
	}
	return result
}
