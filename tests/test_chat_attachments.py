import base64
import io
import unittest
from unittest.mock import patch

from PIL import Image

from mercury import chat_attachments as fit, terminal_outcome
from mercury.control_room import ControlRoomClient, ControlRoomError


class ChatAttachments(unittest.TestCase):
    def setUp(self):
        self.client = ControlRoomClient(".")
        self.request = self.enterContext(patch.object(self.client, "request"))

    def send(self, files, cli="codex"):
        self.client.simple_chat("mind", "card", "猫" * 100, files=files, core={"cli": cli})
        return self.request.call_args.args[2]

    def test_native_batch_and_originals(self):
        buf = io.BytesIO()
        Image.new("RGB", (600, 600)).save(buf, "PNG", compress_level=0)
        data = base64.b64encode(buf.getvalue()).decode()
        image = dict(name="test.png", mime="image/png", data=data)
        files = [image] * 4
        self.assertEqual(self.send(files, "other")["files"], files)
        larger = self.send([image] * 6, "other")
        self.assertEqual(len(larger["files"]), 6)
        self.assertLessEqual(len(fit.encode_body(larger)), fit.MAX_BODY)
        body = self.send(files)
        self.assertLessEqual(len(fit.encode_body(body)), fit.MAX_PROMPT)
        self.assertEqual(len(body["files"]), 4)
        self.assertEqual(image["data"], data)
        self.assertEqual(self.send([image])["files"], [image])
        for item in body["files"]:
            with Image.open(io.BytesIO(base64.b64decode(item["data"]))) as result:
                self.assertEqual(result.size, (600, 600))
                result.verify()

    def test_bad_oversized_image_and_large_document(self):
        for files in ([dict(mime="image/png", data="!" * (fit.MAX_INLINE + 1))],
                      [dict(text="猫" * (3 * fit.MIB))],
                      [dict(mime="image/jpeg", data="AAAA")] * 7):
            with self.assertRaises(ControlRoomError) as caught:
                self.send(files)
            outcome = terminal_outcome.for_error(caught.exception)
            self.assertNotIn("unavailable", outcome.text)
            self.assertIn("Please", outcome.text)
            self.request.assert_not_called()
