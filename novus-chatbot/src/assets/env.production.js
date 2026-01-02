// VM/OpenShift Production Environment Configuration
(function (window) {
  window["env"] = window["env"] || {};

  // Production environment settings
  window["env"]["environment"] = "production";
  
  // Replace VM_IP_ADDRESS with your actual VM IP
  const VM_IP_ADDRESS = "${VM_IP_ADDRESS:-10.196.209.153}";
  window["env"]["baseUrl"] = `http://${VM_IP_ADDRESS}:8000`;
  
  // API endpoints - aligned with API Gateway service
  window["env"]["authTokenUrl"] = `http://${VM_IP_ADDRESS}:8000/auth/login`;
  window["env"]["authRegisterUrl"] = `http://${VM_IP_ADDRESS}:8000/auth/register`;
  window["env"]["streamqueryApiUrl"] = `http://${VM_IP_ADDRESS}:8000/query/stream`;
  window["env"]["queryApiUrl"] = `http://${VM_IP_ADDRESS}:8000/query`;
  window["env"]["historyApiUrl"] = `http://${VM_IP_ADDRESS}:8000/history`;
  window["env"]["uploadApiUrl"] = `http://${VM_IP_ADDRESS}:8000/upload`;
  window["env"]["statusApiUrl"] = `http://${VM_IP_ADDRESS}:8000/status`;
  window["env"]["datasourcesApiUrl"] = `http://${VM_IP_ADDRESS}:8000/datasources`;
  
  // Production feature flags
  window["env"]["enableDebugLogging"] = false;
  window["env"]["enableMockData"] = false;
  
  console.log('🚀 Production Environment Loaded:', `http://${VM_IP_ADDRESS}:8000`);
  
})(this);
