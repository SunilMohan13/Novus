// Dynamic environment configuration for production
const getBaseUrl = (): string => {
  // Check if running in development mode (fallback)
  if (window.location.hostname === 'localhost' || window.location.hostname === '127.0.0.1') {
    return 'http://localhost:8000';
  }
  
  // For deployed environments, use the same host with port 8000
  const protocol = window.location.protocol;
  const hostname = window.location.hostname;
  return `${protocol}//${hostname}:8000`;
};

// Get dynamic base URL
const dynamicBaseUrl = (window as any).env?.baseUrl || getBaseUrl();

export const environment = {
  production: true,
  
  // Dynamic URL configuration
  baseUrl: dynamicBaseUrl,
  
  // API Endpoints with dynamic base URL
  authTokenUrl: (window as any).env?.authTokenUrl || `${dynamicBaseUrl}/auth/login`,
  authRegisterUrl: (window as any).env?.authRegisterUrl || `${dynamicBaseUrl}/auth/register`,
  authTokenKey: 'authToken',
  
  // Main API endpoints - aligned with API Gateway service
  streamqueryApiUrl: (window as any).env?.streamqueryApiUrl || `${dynamicBaseUrl}/query/stream`,
  queryApiUrl: (window as any).env?.queryApiUrl || `${dynamicBaseUrl}/query`,
  historyApiUrl: (window as any).env?.historyApiUrl || `${dynamicBaseUrl}/history`,
  uploadApiUrl: (window as any).env?.uploadApiUrl || `${dynamicBaseUrl}/upload`,
  statusApiUrl: (window as any).env?.statusApiUrl || `${dynamicBaseUrl}/status`,
  datasourcesApiUrl: (window as any).env?.datasourcesApiUrl || `${dynamicBaseUrl}/datasources`,
  
  // Feature flags for production
  enableDebugLogging: (window as any).env?.enableDebugLogging || false,
  enableMockData: (window as any).env?.enableMockData || false
};
