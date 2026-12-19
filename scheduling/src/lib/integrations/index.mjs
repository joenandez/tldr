// Optional integrations Helm core can use. Core reads these lists; an
// integration is one module here, and nothing else in core names a product.
import { academyProviderDefault } from "./academy_provider.mjs";
import { subspaceMemoryProvider } from "./subspace_memory.mjs";

export const providerDefaultResolvers = Object.freeze([academyProviderDefault]);
export const memoryProviders = Object.freeze([subspaceMemoryProvider]);
