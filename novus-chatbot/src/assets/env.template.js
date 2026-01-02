// Environment Template for Dynamic Configuration
// This file can be customized for specific deployment environments

(function (window) {
  window["env"] = window["env"] || {};

  // ===========================================
  // ENVIRONMENT CONFIGURATION
  // ===========================================
  
  // Override these values for specific environments
  // If not set, will auto-detect based on hostname
  
  // Manual override for base URL (optional)
  // window["env"]["baseUrl"] = "http://your-vm-ip:8000";
  
  // Manual override for environment type (optional)
  // window["env"]["environment"] = "production";
  
  // ===========================================
  // API ENDPOINT OVERRIDES (OPTIONAL)
  // ===========================================
  
  // Uncomment and customize for specific environments
  // All endpoints are aligned with API Gateway service
  
  // Authentication endpoints
  // window["env"]["authTokenUrl"] = "http://your-vm-ip:8000/auth/login";
  // window["env"]["authRegisterUrl"] = "http://your-vm-ip:8000/auth/register";
  
  // Main API endpoints
  // window["env"]["streamqueryApiUrl"] = "http://your-vm-ip:8000/query/stream";
  // window["env"]["queryApiUrl"] = "http://your-vm-ip:8000/query";
  // window["env"]["historyApiUrl"] = "http://your-vm-ip:8000/history";
  // window["env"]["uploadApiUrl"] = "http://your-vm-ip:8000/upload";
  // window["env"]["statusApiUrl"] = "http://your-vm-ip:8000/status";
  // window["env"]["datasourcesApiUrl"] = "http://your-vm-ip:8000/datasources";
  
  // ===========================================
  // FEATURE FLAGS
  // ===========================================
  
  // Debug logging (useful for troubleshooting)
  // window["env"]["enableDebugLogging"] = true;
  
  // Mock data for testing
  // window["env"]["enableMockData"] = false;
  
  // ===========================================
  // EXAMPLES FOR DIFFERENT ENVIRONMENTS
  // ===========================================
  
  /*
  // Example 1: VM Deployment
  window["env"]["baseUrl"] = "http://10.196.209.153:8000";
  window["env"]["streamqueryApiUrl"] = "http://10.196.209.153:8000/query/stream";
  window["env"]["historyApiUrl"] = "http://10.196.209.153:8000/history";
  
  // Example 2: OpenShift Deployment
  window["env"]["baseUrl"] = "https://novus.apps.ocp-cluster.com:8000";
  window["env"]["streamqueryApiUrl"] = "https://novus.apps.ocp-cluster.com:8000/query/stream";
  window["env"]["historyApiUrl"] = "https://novus.apps.ocp-cluster.com:8000/history";
  
  // Example 3: Custom Domain
  window["env"]["baseUrl"] = "https://novus.yourcompany.com:8000";
  window["env"]["uploadApiUrl"] = "https://novus.yourcompany.com:8000/upload";
  window["env"]["statusApiUrl"] = "https://novus.yourcompany.com:8000/status";
  window["env"]["datasourcesApiUrl"] = "https://novus.yourcompany.com:8000/datasources";
  */
  
})(this);
