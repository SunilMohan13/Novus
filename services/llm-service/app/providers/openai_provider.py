import logging
from openai import AsyncOpenAI

from ..config import settings

logger = logging.getLogger(__name__)


class OpenAIProvider:
    def __init__(self):
        self._async_client = None
        logger.info("OpenAIProvider initialized")

    @staticmethod
    def _resolve_endpoint():
        """Resolve a consistent (api_key, api_base) pair.

        The LiteLLM master key is ONLY valid against the LiteLLM proxy, so it must
        be paired with the proxy URL. When no proxy URL is configured we route to
        real OpenAI (or a custom OPENAI_API_URL) and MUST use the OpenAI key - never
        the LiteLLM master key, otherwise OpenAI rejects it with a 401.

        Returns:
            (api_key, api_base) where api_base is None for the default OpenAI endpoint.
        """
        if settings.litellm_proxy_url:
            api_base = settings.litellm_proxy_url
            api_key = settings.litellm_master_key or settings.openai_api_key
        else:
            api_base = settings.openai_api_url or None
            api_key = settings.openai_api_key
        return api_key, api_base

    def create_llm(self):
        try:
            from langchain_openai import ChatOpenAI
        except ImportError:
            logger.error("ChatOpenAI not available - langchain_openai not installed")
            return None

        api_key, api_base = self._resolve_endpoint()
        if not api_key:
            logger.error(
                "No OpenAI credentials configured: set OPENAI_API_KEY (direct OpenAI) "
                "or LITELLM_MASTER_KEY together with LITELLM_PROXY_URL (proxy)."
            )
            return None

        try:
            llm = ChatOpenAI(
                model=settings.openai_fallback_model,
                temperature=settings.graph_llm_temperature,
                max_tokens=settings.graph_llm_max_tokens,
                openai_api_key=api_key,
                openai_api_base=api_base,
            )
            
            logger.info(f"Successfully created OpenAI LLM with model: {settings.openai_fallback_model}")
            return llm
            
        except Exception as e:
            logger.error(f"Failed to create OpenAI LLM: {e}")
            return None
    
    def get_async_client(self) -> AsyncOpenAI:
        if self._async_client is None:
            api_key, api_base = self._resolve_endpoint()
            if not api_key:
                raise RuntimeError(
                    "No OpenAI credentials configured: set OPENAI_API_KEY (direct OpenAI) "
                    "or LITELLM_MASTER_KEY together with LITELLM_PROXY_URL (proxy)."
                )

            kwargs = {"api_key": api_key}
            if api_base:
                kwargs["base_url"] = api_base

            self._async_client = AsyncOpenAI(**kwargs)
            logger.info("Created AsyncOpenAI client")
        
        return self._async_client

