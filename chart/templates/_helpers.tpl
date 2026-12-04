{{- define "rafiki.fullname" -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "rafiki.labels" -}}
app.kubernetes.io/name: rafiki
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | quote }}
{{- end -}}

{{- define "rafiki.selectorLabels" -}}
app.kubernetes.io/name: rafiki
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "rafiki.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- if not $tag -}}{{- fail "image.tag is required" -}}{{- end -}}
{{- printf "%s:%s" (required "image.repository is required" .Values.image.repository) $tag -}}
{{- end -}}

{{- define "rafiki.embedded" -}}
{{- if eq .Values.postgres.mode "embedded" }}true{{ end -}}
{{- end -}}

{{/* Name of the Secret that carries the daemon's environment. */}}
{{- define "rafiki.envSecret" -}}
{{- if .Values.externalSecrets.enabled -}}
{{- include "rafiki.fullname" . -}}
{{- else -}}
{{- required "secrets.existingSecret is required unless externalSecrets.enabled" .Values.secrets.existingSecret -}}
{{- end -}}
{{- end -}}

{{- define "rafiki.tlsSecret" -}}
{{- if .Values.tls.existingSecret -}}
{{- .Values.tls.existingSecret -}}
{{- else if .Values.tls.certManager.enabled -}}
{{- printf "%s-control-tls" (include "rafiki.fullname" .) -}}
{{- else -}}
{{- fail "set tls.existingSecret or tls.certManager.enabled: TLS is mandatory on the control listener" -}}
{{- end -}}
{{- end -}}

{{- define "rafiki.mcpSecret" -}}
{{- if .Values.mcp.existingSecret -}}
{{- .Values.mcp.existingSecret -}}
{{- else -}}
{{- printf "%s-mcp" (include "rafiki.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "rafiki.mcpEnabled" -}}
{{- if or .Values.mcp.existingSecret .Values.mcp.config .Values.mcp.externalSecret.template }}true{{ end -}}
{{- end -}}

{{- define "rafiki.oidcEnabled" -}}
{{- if .Values.oidc.issuer }}true{{ end -}}
{{- end -}}

{{/* oidc.toml is a Secret when client_id comes from the secret store, else a ConfigMap. */}}
{{- define "rafiki.oidcFromSecret" -}}
{{- if .Values.oidc.clientIdRemoteRef.key }}true{{ end -}}
{{- end -}}

{{/* Embedded mode keeps data, state and cache (which holds the downloaded
Postgres tree) on one volume, so the tree is fetched once. */}}
{{- define "rafiki.xdgEnv" -}}
- name: XDG_DATA_HOME
  value: /var/lib/rafiki/data
- name: XDG_STATE_HOME
  value: /var/lib/rafiki/state
- name: XDG_CACHE_HOME
  value: /var/lib/rafiki/cache
{{- end -}}
