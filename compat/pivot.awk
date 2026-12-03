# Reads "lang<TAB>scenario<TAB>variant<TAB>metric<TAB>value" lines in any
# order and prints a markdown table of medians with the lowest and highest
# value of each. Used by bench.sh and bench-on-target.sh. Sorting is done
# here because the sort of a small BusyBox has no -k.
{
	row = $2 "\t" $3 "\t" $4
	key = row "\t" $1
	if (!(row in seen)) { seen[row] = 1; order[++rows] = row }
	vals[key, ++n[key]] = $5 ""
}
# summary sorts the values of key and returns "median [lowest - highest]",
# leaving the median in val[key].
function summary(key,   i, j, v, a, c) {
	c = n[key]
	if (!c) return ""
	for (i = 1; i <= c; i++) {
		v = vals[key, i]
		for (j = i - 1; j >= 1 && a[j] + 0 > v + 0; j--) a[j + 1] = a[j]
		a[j + 1] = v
	}
	val[key] = a[int((c + 1) / 2)]
	return val[key] " [" a[1] " - " a[c] "]"
}
END {
	for (i = 2; i <= rows; i++) {
		v = order[i]
		for (j = i - 1; j >= 1 && order[j] "" > v ""; j--) order[j + 1] = order[j]
		order[j + 1] = v
	}
	print "| Scenario | Variant | Metric | ubusio | libubus | ubusio / libubus |"
	print "|---|---|---|---:|---:|---:|"
	for (i = 1; i <= rows; i++) {
		split(order[i], p, "\t")
		gk = order[i] "\tubusio"; ck = order[i] "\tlibubus"
		g = summary(gk); c = summary(ck)
		ratio = (g != "" && c != "" && val[ck] + 0 != 0) ? sprintf("%.2f", val[gk] / val[ck]) : "-"
		printf "| %s | %s | %s | %s | %s | %s |\n", p[1], p[2], p[3], g, c, ratio
	}
}
