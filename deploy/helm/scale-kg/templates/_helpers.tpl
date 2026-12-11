{{- define "scale-kg.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "scale-kg.fullname" -}}
{{- printf "%s-%s" .Release.Name (include "scale-kg.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "scale-kg.labels" -}}
app.kubernetes.io/name: {{ include "scale-kg.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
