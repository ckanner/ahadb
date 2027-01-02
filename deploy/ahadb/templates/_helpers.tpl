{{- define "ahadb.check" -}}
{{- $v := .Values -}}
{{- if not (regexMatch "^[a-z][a-z0-9-]{0,22}[a-z0-9]$" .Release.Name) -}}
  {{- fail "use a 2-24 character lowercase DNS release name" -}}
{{- end -}}
{{- if not (regexMatch "^[a-z0-9]+([.-][a-z0-9]+)+(/[a-z0-9]+([._-][a-z0-9]+)*)+@sha256:[a-f0-9]{64}$" (required "a pinned ahadb image is required" $v.image)) -}}
  {{- fail "image must be registry/repository@sha256:digest" -}}
{{- end -}}
{{- if hasSuffix (repeat 64 "0") $v.image -}}{{ fail "zero image digest" }}{{- end -}}
{{- if or (not $v.deploymentID) (not $v.identityPrefix) -}}{{ fail "missing deployment identity" }}{{- end -}}
{{- if or (not $v.attachmentPrefix) (eq $v.attachmentPrefix $v.identityPrefix) -}}
  {{- fail "separate attachment proof and identity Secrets are required" -}}
{{- end -}}
{{- $namespaces := list .Release.Namespace $v.operators $v.clients $v.storageProxy -}}
{{- if ne (len (uniq $namespaces)) 4 -}}
  {{- fail "isolate the release, operators, clients and storage proxy in distinct namespaces" -}}
{{- end -}}
{{- range $name := $namespaces -}}
  {{- if or (eq $name "default") (hasPrefix "kube-" $name) -}}
    {{- fail "use dedicated application namespaces" -}}
  {{- end -}}
{{- end -}}
{{- if eq $v.cloud "eks" -}}
  {{- if hasKey $v "diskProject" -}}{{ fail "diskProject is only for VKE" }}{{- end -}}
  {{- if or (ne $v.driver "ebs.csi.aws.com") (ne $v.diskType "gp3") (not (regexMatch "^[a-z]{2}-[a-z]+-[1-9]$" $v.region)) -}}
    {{- fail "invalid EKS region or EBS profile" -}}
  {{- end -}}
{{- else if eq $v.cloud "vke" -}}
  {{- if not $v.diskProject -}}{{ fail "missing VKE diskProject" }}{{- end -}}
  {{- if or (ne $v.driver "ebs.csi.volcengine.com") (ne $v.diskType "ESSD_PL0") (not (regexMatch "^cn-[a-z]+$" $v.region)) -}}
    {{- fail "invalid VKE region or EBS profile" -}}
  {{- end -}}
  {{- if not (semverCompare "~1.36.0-0" .Capabilities.KubeVersion.Version) -}}{{ fail "VKE profile requires Kubernetes 1.36" }}{{- end -}}
{{- else -}}{{ fail "choose an EKS or VKE profile" }}{{- end -}}
{{- if or (ne (len $v.zones) 3) (ne (len (uniq $v.zones)) 3) -}}{{ fail "three distinct zones required" }}{{- end -}}
{{- range $zone := $v.zones -}}
  {{- $pattern := printf "^%s%s[a-z]$" $.Values.region (ternary "-" "" (eq $.Values.cloud "vke")) -}}
  {{- if or (gt (len $zone) 20) (not (regexMatch $pattern $zone)) -}}{{ fail "zone does not match region" }}{{- end -}}
{{- end -}}
{{- end -}}

{{- define "ahadb.labels" -}}
app.kubernetes.io/name: ahadb
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/component: {{ .role }}
ahadb.io/deployment: {{ .root.Values.deploymentID | quote }}
{{- if .zone }}
ahadb.io/zone: {{ .zone | quote }}
{{- end }}
{{- end }}

{{- define "ahadb.budget" -}}
cpu: {{ printf "%dm" (int .cpuMilli) | quote }}
memory: {{ printf "%dMi" (int .memoryMiB) | quote }}
ephemeral-storage: {{ printf "%dMi" (add .scratchMiB 256) | quote }}
{{- end }}
