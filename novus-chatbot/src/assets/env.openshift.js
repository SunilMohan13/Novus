// OpenShift Environment Configuration
(function (window) {
  window["env"] = window["env"] || {};

  // OpenShift environment settings
  window["env"]["environment"] = "openshift";
  
  // OpenShift route configuration
  // Replace with your actual OpenShift route
  const OPENSHIFT_ROUTE = "${OPENSHIFT_ROUTE:-incident-copilot.apps.ocp-cluster.com}";
  const PROTOCOL = "${PROTOCOL:-https}";
  const PORT = "${API_PORT:-8000}";
  
  window["env"]["baseUrl"] = `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}`;
  
  // API endpoints - aligned with API Gateway service
  window["env"]["authTokenUrl"] = `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}/auth/login`;
  window["env"]["authRegisterUrl"] = `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}/auth/register`;
  window["env"]["streamqueryApiUrl"] = `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}/query/stream`;
  window["env"]["queryApiUrl"] = `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}/query`;
  window["env"]["historyApiUrl"] = `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}/history`;
  window["env"]["uploadApiUrl"] = `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}/upload`;
  window["env"]["statusApiUrl"] = `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}/status`;
  window["env"]["datasourcesApiUrl"] = `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}/datasources`;
  
  // OpenShift feature flags
  window["env"]["enableDebugLogging"] = false;
  window["env"]["enableMockData"] = false;
  
  console.log('☁️ OpenShift Environment Loaded:', `${PROTOCOL}://${OPENSHIFT_ROUTE}:${PORT}`);
  
})(this);
