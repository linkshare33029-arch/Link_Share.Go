package main

import (
	"fmt"
	"html"
	"strings"
)

const DefaultAboutText = "<b><i>✨ ᴀʙᴏᴜᴛ ᴍᴇ</i></b>\\n\\n" +
	"<i>{bot_mention} helps users find and join shared communities. " +
	"Choose an option on Start to receive an invitation, then open it in Telegram and follow the steps. " +
	"Private communities may require approval. If an invitation expires, return to the original link for a fresh one.</i>\\n\\n" +
	"<b>✦ ɪɴғᴏʀᴍᴀᴛɪᴏɴ</b>\\n" +
	"<b>➤ ɴᴀᴍᴇ : {bot_mention}</b>\\n" +
	"<b>➤ ᴄʀᴇᴀᴛᴏʀ : ʏᴜᴛᴀ</b>\\n" +
	"<b>➤ ᴏᴡɴᴇʀ : 𝓚𝔂ᴏᴋᴏ</b>\\n" +
	"<b>➤ ᴍᴀᴅᴇ ғᴏʀ : {anime}</b>\\n" +
	"<b>➤ ᴠᴇʀsɪᴏɴ : ✧ ᴠ 0.1 ⚡</b>"

func renderAbout(botInfo *User) string {
	botName := html.EscapeString(botInfo.FullName())
	botMention := botName
	if botInfo.Username != "" {
		username := html.EscapeString(botInfo.Username)
		botMention = fmt.Sprintf(`<a href="https://t.me/%s">%s</a>`, username, botName)
	}
	anime := `<a href="http://t.me/lexianime">Lexi Anime</a>`
	replacer := strings.NewReplacer(
		"{bot_name}", botName,
		"{bot_mention}", botMention,
		"{anime}", anime,
	)
	return replacer.Replace(DefaultAboutText)
}
