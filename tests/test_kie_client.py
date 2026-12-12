import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from kie_client import (
    KIEError,
    KIEQuotaError,
    KIE_CHAT_MODELS,
    KIE_IMAGE_EDIT_MODELS,
    KIE_IMAGE_MODELS,
    KIE_TRANSCRIPTION_MODELS,
    _validate,
    chat,
    chat_structured,
    image_edit_input,
    image_input,
    model_base_url,
)


class KIEContractTests(unittest.TestCase):
    def test_models_match_psychobot_configuration(self):
        self.assertEqual(KIE_CHAT_MODELS, ("gemini-3-flash", "gemini-2.5-flash"))
        self.assertIn("elevenlabs/speech-to-text", KIE_TRANSCRIPTION_MODELS)
        self.assertIn("seedream/4.5-text-to-image", KIE_IMAGE_MODELS)
        self.assertIn("seedream/4.5-edit", KIE_IMAGE_EDIT_MODELS)

    def test_chat_endpoint_is_the_psychobot_openai_compatible_shape(self):
        self.assertEqual(
            model_base_url("https://api.kie.ai", "gemini-3-flash"),
            "https://api.kie.ai/gemini-3-flash/v1",
        )

    def test_kie_error_and_quota_response_handling(self):
        with self.assertRaises(KIEQuotaError):
            _validate(200, {"code": 400, "message": "insufficient credit balance"}, "test")
        with self.assertRaises(KIEError):
            _validate(503, {"message": "maintenance"}, "test")
        self.assertEqual(_validate(200, {"code": 200, "data": 1014.79}, "test"), {"code": 200, "data": 1014.79})

    def test_image_payloads_match_supported_models(self):
        self.assertEqual(image_input("seedream/4.5-text-to-image", "tarot card")["aspect_ratio"], "3:4")
        self.assertEqual(image_input("google/imagen4-fast", "wide landscape")["aspect_ratio"], "4:3")
        edit = image_edit_input("seedream/4.5-edit", "portrait", "https://example.test/image.jpg")
        self.assertEqual(edit["image_urls"], ["https://example.test/image.jpg"])
        with self.assertRaises(KIEError):
            image_input("unknown", "test")


class KIEAsyncContractTests(unittest.IsolatedAsyncioTestCase):
    async def test_chat_and_chat_structured_reject_finish_reason_error(self):
        fake_response = MagicMock()
        fake_response.status_code = 200
        fake_response.text = '{"choices":[{"message":{"content":"partial"},"finish_reason":"error"}]}'
        fake_response.json.return_value = {
            "choices": [{"message": {"content": "partial"}, "finish_reason": "error"}]
        }
        fake_client = AsyncMock()
        fake_client.__aenter__.return_value = fake_client
        fake_client.__aexit__.return_value = False
        fake_client.post = AsyncMock(return_value=fake_response)

        with patch("kie_client.httpx.AsyncClient", return_value=fake_client):
            with self.assertRaises(KIEError) as cm_chat:
                await chat("k", "https://api.kie.ai", "gemini-3-flash", [{"role": "user", "content": "hi"}])
            self.assertIn("finish_reason=error", str(cm_chat.exception))

            with self.assertRaises(KIEError) as cm_struct:
                await chat_structured("k", "https://api.kie.ai", "gemini-3-flash", [{"role": "user", "content": "hi"}])
            self.assertIn("finish_reason=error", str(cm_struct.exception))


if __name__ == "__main__":
    unittest.main()
