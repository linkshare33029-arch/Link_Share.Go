package main

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
)

func BenchmarkNormalizeChatID(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := normalizeChatID("1001234567890"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSmallCapsLabel(b *testing.B) {
	label := "Replace Chat Destination"
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = smallCapsLabel(label)
	}
}

func BenchmarkMainKeyboard1000Chats(b *testing.B) {
	items := make([]ChatDoc, 1000)
	for i := range items {
		items[i] = ChatDoc{Title: fmt.Sprintf("Channel %d", i), Code: fmt.Sprintf("code%d", i)}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = mainKeyboard(items, i%50, "", true)
	}
}

func BenchmarkParseBroadcastRecipientIDs(b *testing.B) {
	var builder strings.Builder
	for i := 1; i <= 1000; i++ {
		if i > 1 {
			builder.WriteByte(',')
		}
		builder.WriteString(strconv.Itoa(i))
	}
	input := builder.String()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = parseBroadcastRecipientIDs(input)
	}
}

func BenchmarkBSONToPlain(b *testing.B) {
	input := bson.M{
		"nested": bson.M{
			"items": bson.A{
				bson.M{"id": int64(1), "enabled": true},
				bson.M{"id": int64(2), "enabled": false},
			},
		},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = bsonToPlain(input)
	}
}

func BenchmarkRandomDeepCode(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := randomDeepCode(25); err != nil {
			b.Fatal(err)
		}
	}
}
