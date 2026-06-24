"""ComfyUI API client for queueing prompts and downloading results."""

import json
import time
import urllib.parse
from pathlib import Path

import httpx


class ComfyUIClient:
    def __init__(self, base_url: str, timeout: int = 300, poll_interval: float = 3.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.poll_interval = poll_interval
        self.client = httpx.Client(timeout=httpx.Timeout(timeout, connect=30))

    def load_workflow(self, workflow_path: str | Path) -> dict:
        with open(workflow_path) as f:
            return json.load(f)

    def fill_workflow(self, workflow: dict, *, prompt: str, seed: int = 0,
                      width: int | None = None, height: int | None = None,
                      filename_prefix: str = "ComfyUI") -> dict:
        filled = json.loads(json.dumps(workflow))
        for node_id, node in filled.items():
            ct = node.get("class_type", "")
            inputs = node.get("inputs", {})
            if ct == "CLIPTextEncode" and "{{prompt}}" in str(inputs.get("text", "")):
                inputs["text"] = prompt
            if ct == "KSampler" and "{{seed}}" in str(inputs.get("seed", "")):
                inputs["seed"] = seed
            if ct == "EmptySD3LatentImage":
                if width is not None:
                    inputs["width"] = width
                if height is not None:
                    inputs["height"] = height
            if ct == "SaveImage":
                inputs["filename_prefix"] = filename_prefix
        return filled

    def queue_prompt(self, workflow: dict) -> str:
        resp = self.client.post(f"{self.base_url}/prompt", json={"prompt": workflow})
        resp.raise_for_status()
        data = resp.json()
        prompt_id = data["prompt_id"]
        return prompt_id

    def wait_for_completion(self, prompt_id: str) -> dict:
        start = time.time()
        while time.time() - start < self.timeout:
            resp = self.client.get(f"{self.base_url}/history/{prompt_id}")
            if resp.status_code == 200:
                data = resp.json()
                if prompt_id in data:
                    status = data[prompt_id].get("status", {})
                    if status.get("completed", False) or status.get("status_str") == "success":
                        return data[prompt_id]
                    if status.get("status_str") == "error":
                        raise RuntimeError(f"ComfyUI error: {status}")
            time.sleep(self.poll_interval)
        raise TimeoutError(f"ComfyUI prompt {prompt_id} timed out after {self.timeout}s")

    def get_output_images(self, history: dict) -> list[dict]:
        outputs = history.get("outputs", {})
        images = []
        for node_id, node_output in outputs.items():
            for img in node_output.get("images", []):
                images.append({
                    "filename": img["filename"],
                    "subfolder": img.get("subfolder", ""),
                    "type": img.get("type", "output"),
                })
        return images

    def download_image(self, image_info: dict, output_dir: str | Path,
                       target_name: str | None = None) -> Path:
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        params = {
            "filename": image_info["filename"],
            "subfolder": image_info.get("subfolder", ""),
            "type": image_info.get("type", "output"),
        }
        url = f"{self.base_url}/view?{urllib.parse.urlencode(params)}"
        resp = self.client.get(url)
        resp.raise_for_status()
        if target_name:
            out_path = output_dir / f"{target_name}.png"
        else:
            out_path = output_dir / image_info["filename"]
        out_path.write_bytes(resp.content)
        return out_path

    def generate(self, workflow_path: str | Path, prompt: str, output_dir: str | Path,
                 seed: int = 0, width: int | None = None, height: int | None = None,
                 filename_prefix: str = "ComfyUI", output_name: str | None = None) -> list[Path]:
        workflow = self.load_workflow(workflow_path)
        filled = self.fill_workflow(workflow, prompt=prompt, seed=seed,
                                    width=width, height=height,
                                    filename_prefix=filename_prefix)
        prompt_id = self.queue_prompt(filled)
        history = self.wait_for_completion(prompt_id)
        images = self.get_output_images(history)
        paths = []
        for img in images:
            p = self.download_image(img, output_dir, target_name=output_name)
            paths.append(p)
        return paths

    def close(self):
        self.client.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
