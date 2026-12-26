{{- define "blinkut.fullname" -}}
{{- printf "%s" .Release.Name | trunc 40 | trimSuffix "-" -}}
{{- end -}}

{{- define "blinkut.labels" -}}
app.kubernetes.io/part-of: blinkut
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{/* The address of one of the services, e.g. include "blinkut.url" (list . "catalog") */}}
{{- define "blinkut.url" -}}
{{- $root := index . 0 -}}{{- $name := index . 1 -}}
http://{{ include "blinkut.fullname" $root }}-{{ $name }}:{{ (index $root.Values.services $name).port }}
{{- end -}}

{{- define "blinkut.secretName" -}}
{{- .Values.secrets.existingSecret | default (printf "%s-secrets" (include "blinkut.fullname" .)) -}}
{{- end -}}

{{- define "blinkut.databaseUrl" -}}
{{- if .Values.postgres.enabled -}}
postgresql://postgres:{{ .Values.postgres.password }}@{{ include "blinkut.fullname" . }}-postgres:5432/blinkut
{{- else -}}
{{- required "set databaseUrl (or postgres.enabled=true)" .Values.databaseUrl -}}
{{- end -}}
{{- end -}}

{{- define "blinkut.redisUrl" -}}
{{- if .Values.redis.enabled -}}
redis://{{ include "blinkut.fullname" . }}-redis:6379/0
{{- else -}}
{{- required "set redisUrl (or redis.enabled=true)" .Values.redisUrl -}}
{{- end -}}
{{- end -}}
