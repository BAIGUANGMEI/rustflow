{{- define "rustflow.name" -}}
{{- printf "%s-rf" .Release.Name -}}
{{- end -}}

{{- define "rustflow.image" -}}
{{- printf "%s:%s" (required "set image.repository" .Values.image.repository) (default .Chart.AppVersion .Values.image.tag) | quote -}}
{{- end -}}

{{- define "rustflow.security" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
runAsNonRoot: true
runAsUser: 10001
runAsGroup: 10001
capabilities:
  drop: ["ALL"]
seccompProfile:
  type: RuntimeDefault
{{- end -}}
