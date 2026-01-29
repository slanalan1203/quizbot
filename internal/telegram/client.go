//go:build !solution

package telegram

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strconv"
)

const apiURL = "https://api.telegram.org/bot%s/%s"

// HTTPClient реализует Client через HTTP API Telegram.
type HTTPClient struct {
	token      string
	httpClient *http.Client
}

// NewHTTPClient создаёт нового HTTP клиента Telegram.
func NewHTTPClient(token string) *HTTPClient {
	return &HTTPClient{
		token:      token,
		httpClient: &http.Client{},
	}
}

// SendMessage отправляет сообщение.
func (c *HTTPClient) SendMessage(chatID int64, text string, opts *SendOptions) (*Message, error) {
	params := map[string]interface{}{
		"chat_id": chatID,
		"text":    text,
	}

	if opts != nil {
		if opts.ParseMode != "" {
			params["parse_mode"] = opts.ParseMode
		}

		if opts.ReplyMarkup != nil {
			params["reply_markup"] = opts.ReplyMarkup
		}
	}

	raw, err := c.doRequest("sendMessage", params)
	if err != nil {
		return nil, err
	}

	var msg Message
	if err := json.Unmarshal(raw, &msg); err != nil {
		return nil, err
	}

	return &msg, nil
}

// EditMessage редактирует сообщение.
func (c *HTTPClient) EditMessage(
	chatID int64,
	messageID int,
	text string,
	opts *SendOptions,
) error {
	params := map[string]interface{}{
		"chat_id":    chatID,
		"message_id": messageID,
		"text":       text,
	}

	if opts != nil {
		if opts.ParseMode != "" {
			params["parse_mode"] = opts.ParseMode
		}

		if opts.ReplyMarkup != nil {
			params["reply_markup"] = opts.ReplyMarkup
		}
	}

	_, err := c.doRequest("editMessageText", params)

	return err
}

// DeleteMessage удаляет сообщение.
func (c *HTTPClient) DeleteMessage(chatID int64, messageID int) error {
	params := map[string]interface{}{
		"chat_id":    chatID,
		"message_id": messageID,
	}
	_, err := c.doRequest("deleteMessage", params)

	return err
}

// AnswerCallback отвечает на callback query.
func (c *HTTPClient) AnswerCallback(callbackID string, text string) error {
	params := map[string]interface{}{
		"callback_query_id": callbackID,
	}
	if text != "" {
		params["text"] = text
	}

	_, err := c.doRequest("answerCallbackQuery", params)

	return err
}

// GetUpdates получает обновления.
func (c *HTTPClient) GetUpdates(offset int, timeout int) ([]Update, error) {
	params := map[string]interface{}{}
	if offset > 0 {
		params["offset"] = offset
	}

	if timeout > 0 {
		params["timeout"] = timeout
	}

	raw, err := c.doRequest("getUpdates", params)
	if err != nil {
		return nil, err
	}

	var updates []Update
	if err := json.Unmarshal(raw, &updates); err != nil {
		return nil, err
	}

	return updates, nil
}

// GetFile получает информацию о файле.
func (c *HTTPClient) GetFile(fileID string) (string, error) {
	params := map[string]interface{}{
		"file_id": fileID,
	}

	raw, err := c.doRequest("getFile", params)
	if err != nil {
		return "", err
	}

	var payload struct {
		FilePath string `json:"file_path"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return "", err
	}

	if payload.FilePath == "" {
		return "", errors.New("empty file_path")
	}

	return payload.FilePath, nil
}

// DownloadFile скачивает файл.
func (c *HTTPClient) DownloadFile(filePath string) ([]byte, error) {
	url := fmt.Sprintf("https://api.telegram.org/file/bot%s/%s", c.token, filePath)

	resp, err := c.httpClient.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= http.StatusBadRequest {
		return nil, fmt.Errorf("download failed: status %d", resp.StatusCode)
	}

	return io.ReadAll(resp.Body)
}

// SendDocument отправляет файл как документ.
func (c *HTTPClient) SendDocument(chatID int64, fileName string, data []byte) error {
	var body bytes.Buffer

	writer := multipart.NewWriter(&body)

	if err := writer.WriteField("chat_id", strconv.FormatInt(chatID, 10)); err != nil {
		writer.Close()
		return err
	}

	part, err := writer.CreateFormFile("document", fileName)
	if err != nil {
		writer.Close()
		return err
	}

	if _, err = part.Write(data); err != nil {
		writer.Close()
		return err
	}

	if err = writer.Close(); err != nil {
		return err
	}

	url := fmt.Sprintf(apiURL, c.token, "sendDocument")

	resp, err := c.httpClient.Post(url, writer.FormDataContentType(), &body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	respData, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	var result struct {
		OK    bool   `json:"ok"`
		Error string `json:"description"`
	}
	if err := json.Unmarshal(respData, &result); err != nil {
		return err
	}

	if !result.OK {
		return fmt.Errorf("telegram api error: %s", result.Error)
	}

	return nil
}

// doRequest выполняет запрос к Telegram API.
func (c *HTTPClient) doRequest(
	method string,
	params map[string]interface{},
) (json.RawMessage, error) {
	url := fmt.Sprintf(apiURL, c.token, method)

	body, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var result struct {
		OK     bool            `json:"ok"`
		Result json.RawMessage `json:"result"`
		Error  string          `json:"description"`
	}

	if err := json.Unmarshal(data, &result); err != nil {
		return nil, err
	}

	if !result.OK {
		return nil, fmt.Errorf("telegram api error: %s", result.Error)
	}

	return result.Result, nil
}
