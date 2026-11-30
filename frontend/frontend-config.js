// Public API endpoint for the deployed Render backend.
window.JOBAPI_BACKEND_URL = "https://uk-sponsorship-jobs-api.onrender.com";
// Admin dashboard API configuration. Flask serves the dashboard same-origin locally.
window.FRONTEND_CONFIG = {
  API_BASE_URL: window.location.port === "5001" ? "" : window.JOBAPI_BACKEND_URL
};
window.API_BASE_URL = window.FRONTEND_CONFIG.API_BASE_URL;
