// This file can be replaced during build by using the `fileReplacements` array.
// `ng build` replaces `environment.ts` with `environment.prod.ts`.
// The list of file replacements can be found in `angular.json`.

// Dynamic environment configuration that adapts to deployment context
const getBaseUrl = (): string => {
  // Check if running in development mode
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
  production: false,
  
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
  
  // Feature flags
  enableDebugLogging: (window as any).env?.enableDebugLogging || true,
  enableMockData: (window as any).env?.enableMockData || false
};

/*
 * For easier debugging in development mode, you can import the following file
 * to ignore zone related error stack frames such as `zone.run`, `zoneDelegate.invokeTask`.
 *
 * This import should be commented out in production mode because it will have a negative impact
 * on performance if an error is thrown.
 */
// import 'zone.js/plugins/zone-error';  // Included with Angular CLI.
